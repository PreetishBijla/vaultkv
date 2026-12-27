package io.vaultkv.engine;

import io.vaultkv.index.KeyDir;
import io.vaultkv.wal.Op;
import io.vaultkv.wal.WalRecord;
import io.vaultkv.wal.WalSegment;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * The storage engine: an append-only log of segment files plus an in-memory index.
 *
 * <p>Three locks, always taken in this order:
 * <ol>
 *   <li>compactionLock: one compaction or reset at a time
 *   <li>lifecycle: shared while files are in use, exclusive to close or remove them
 *   <li>writeLock: one committer at a time, so index order matches log order
 * </ol>
 * Reads never wait for a disk sync. The sections below follow the path of a request.
 */
public final class StorageEngine implements AutoCloseable {

    // ==== State ====

    // Bounds the memory and delay of one group commit
    private static final int MAX_BATCH_BYTES = 4 * 1024 * 1024;

    private final Path dir;
    private final long maxSegmentBytes;
    private final boolean syncEveryWrite;
    private final KeyDir keyDir = new KeyDir();
    private final Map<Integer, WalSegment> segments = new ConcurrentHashMap<>();

    // Shared while files are in use; exclusive to close, reset or remove compacted segments
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    // One writer at a time, so index order always matches log order
    private final ReentrantLock writeLock = new ReentrantLock();
    // Writes waiting for the next group commit, oldest first
    private final Queue<Pending> pending = new ConcurrentLinkedQueue<>();

    private final ReentrantLock compactionLock = new ReentrantLock();
    private final Condition appended = writeLock.newCondition(); // wakes followers' streams

    // File ids: n > 0 is n.wal; -n is n.base, the compacted form of everything up to n
    private volatile int baseId; // 0 or negative, written under compactionLock
    private int activeId;    // guarded by writeLock
    private long activeSize; // guarded by writeLock
    private volatile long nextLsn = 1; // written under writeLock
    // Compaction may have dropped delete markers up to this LSN
    private volatile long compactedLsn;
    private boolean closed;  // guarded by lifecycle

    // ==== Open and crash recovery ====

    private StorageEngine(Path dir, long maxSegmentBytes, boolean syncEveryWrite) {
        this.dir = dir;
        this.maxSegmentBytes = maxSegmentBytes;
        this.syncEveryWrite = syncEveryWrite;
    }

    public static StorageEngine open(Path dir, long maxSegmentBytes, boolean syncEveryWrite)
            throws IOException {
        Files.createDirectories(dir);
        StorageEngine engine = new StorageEngine(dir, maxSegmentBytes, syncEveryWrite);
        try {
            engine.load();
        } catch (IOException | RuntimeException e) {
            engine.close();
            throw e;
        }
        return engine;
    }

    private void load() throws IOException {
        List<String> names;
        try (Stream<Path> files = Files.list(dir)) {
            names = files.map(p -> p.getFileName().toString()).toList();
        }
        int covered = ids(names, ".base").stream().reduce(0, Math::max);

        // Clean up whatever an interrupted compaction left behind
        for (String name : names) {
            if (name.endsWith(".tmp")) {
                Files.delete(dir.resolve(name));
            }
        }
        for (int id : ids(names, ".base")) {
            if (id < covered) {
                Files.delete(path(-id));
            }
        }
        List<Integer> wals = new ArrayList<>();
        for (int id : ids(names, ".wal")) {
            if (id <= covered) {
                Files.delete(path(id));
            } else {
                wals.add(id);
            }
        }

        if (covered > 0) {
            baseId = -covered;
            openSegment(baseId).scan((r, offset) -> {
                apply(baseId, offset, r);
                compactedLsn = r.lsn();
            });
        }
        for (int i = 0; i < wals.size(); i++) { // oldest first, so later records win
            int id = wals.get(i);
            WalSegment segment = openSegment(id);
            if (i < wals.size() - 1) {
                segment.scan((r, offset) -> apply(id, offset, r));
            } else {
                segment.recover((r, offset) -> apply(id, offset, r));
            }
        }
        if (wals.isEmpty()) {
            activeId = covered + 1;
            openSegment(activeId);
        } else {
            activeId = wals.getLast();
        }
        activeSize = Files.size(path(activeId));
    }

    private static List<Integer> ids(List<String> names, String suffix) {
        return names.stream()
                .filter(n -> n.matches("\\d+\\" + suffix))
                .map(n -> Integer.parseInt(n.substring(0, n.length() - suffix.length())))
                .sorted()
                .toList();
    }

    // ==== Public API: get, put, delete ====

    public Optional<byte[]> get(byte[] key) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            KeyDir.Location at = keyDir.get(key);
            if (at == null) {
                return Optional.empty();
            }
            // Read the whole record in one positional read so the CRC is verified
            long start = at.valueOffset() - key.length - WalRecord.HEADER_SIZE;
            int length = WalRecord.HEADER_SIZE + key.length + at.valueSize();
            return Optional.of(segments.get(at.fileId()).read(start, length).value());
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    public void put(byte[] key, byte[] value) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            write(Op.PUT, key, value);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /** Returns false, and writes nothing, if the key does not exist. */
    public boolean delete(byte[] key) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            return write(Op.DELETE, key, new byte[0]);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    public int keyCount() {
        return keyDir.size();
    }

    // ==== Group commit: queue, one sync, then publish to the index ====

    /** A write waiting to be committed. The result fields are guarded by writeLock. */
    private static final class Pending {
        final Op op;
        final byte[] key;
        final byte[] value;
        boolean done;
        boolean committed;
        boolean changed; // false for a delete of a missing key
        Exception failure;

        Pending(Op op, byte[] key, byte[] value) {
            this.op = op;
            this.key = key;
            this.value = value;
        }
    }

    /**
     * Group commit. Each writer queues its write and waits for the lock. Whoever gets it
     * commits everything queued so far with one sync, so the writers behind it find their
     * work already done. A lone writer is a batch of one and never waits for company.
     */
    private boolean write(Op op, byte[] key, byte[] value) throws IOException {
        new WalRecord(0, 0, op, key, value); // reject bad sizes before they can join a batch
        Pending mine = new Pending(op, key, value);
        pending.add(mine);
        writeLock.lock();
        try {
            while (!mine.done) {
                commitBatch();
            }
        } finally {
            writeLock.unlock();
        }
        if (!mine.committed) {
            throw new IOException("write failed", mine.failure);
        }
        return mine.changed;
    }

    private void commitBatch() {
        List<Pending> batch = new ArrayList<>();
        int bytes = 0;
        while (bytes < MAX_BATCH_BYTES && !pending.isEmpty()) {
            Pending p = pending.poll();
            batch.add(p);
            bytes += WalRecord.HEADER_SIZE + p.key.length + p.value.length;
        }
        try {
            List<WalRecord> records = new ArrayList<>(batch.size());
            // Whether a key exists once the earlier writes in this batch are applied
            Map<ByteBuffer, Boolean> staged = new HashMap<>();
            long lsn = nextLsn;
            long now = System.currentTimeMillis();
            for (Pending p : batch) {
                ByteBuffer key = ByteBuffer.wrap(p.key);
                if (p.op == Op.DELETE) {
                    Boolean exists = staged.get(key);
                    if (!(exists != null ? exists : keyDir.get(p.key) != null)) {
                        continue;
                    }
                }
                records.add(new WalRecord(lsn++, now, p.op, p.key, p.value));
                staged.put(key, p.op == Op.PUT);
                p.changed = true;
            }
            appendAll(records);
            batch.forEach(p -> p.committed = true);
        } catch (IOException | RuntimeException e) {
            batch.forEach(p -> p.failure = e);
        } finally {
            batch.forEach(p -> p.done = true);
        }
    }

    /** Appends with one sync per segment touched. Call with writeLock held. */
    private void appendAll(List<WalRecord> records) throws IOException {
        int from = 0;
        while (from < records.size()) {
            if (activeSize > 0
                    && activeSize + records.get(from).sizeInBytes() > maxSegmentBytes) {
                rotate();
            }
            long end = activeSize + records.get(from).sizeInBytes();
            int to = from + 1;
            while (to < records.size()
                    && end + records.get(to).sizeInBytes() <= maxSegmentBytes) {
                end += records.get(to++).sizeInBytes();
            }
            List<WalRecord> chunk = records.subList(from, to);
            long offset = segments.get(activeId).appendAll(chunk);
            for (WalRecord record : chunk) {
                apply(activeId, offset, record); // visible to readers only after the sync
                offset += record.sizeInBytes();
            }
            activeSize = offset;
            appended.signalAll();
            from = to;
        }
    }

    private void apply(int fileId, long offset, WalRecord r) {
        if (r.op() == Op.PUT) {
            long valueOffset = offset + WalRecord.HEADER_SIZE + r.key().length;
            keyDir.put(r.key(),
                    new KeyDir.Location(fileId, valueOffset, r.value().length, r.timestamp()));
        } else {
            keyDir.remove(r.key());
        }
        nextLsn = Math.max(nextLsn, r.lsn() + 1);
    }

    private void rotate() throws IOException {
        segments.get(activeId).sync(); // a sealed segment must be complete on disk
        openSegment(activeId + 1);
        activeId++;
        activeSize = 0;
    }

    // ==== Compaction: copy live records, rename, then swap the index ====

    /**
     * Rewrites the old base and all sealed segments into a new base holding only live data.
     * Reads and writes continue meanwhile. Returns false if there is nothing sealed.
     */
    public boolean compact() throws IOException {
        compactionLock.lock();
        try {
            List<Integer> sources = new ArrayList<>();
            int covered;
            lifecycle.readLock().lock();
            try {
                checkOpen();
                writeLock.lock();
                try {
                    covered = activeId - 1;
                    if (baseId != 0) {
                        sources.add(baseId);
                    }
                    segments.keySet().stream()
                            .filter(id -> id > 0 && id <= covered)
                            .sorted()
                            .forEach(sources::add);
                } finally {
                    writeLock.unlock();
                }
                if (sources.isEmpty() || sources.getLast() < 0) {
                    return false;
                }
                writeBase(sources, covered);
            } finally {
                lifecycle.readLock().unlock();
            }
            retire(sources);
            return true;
        } finally {
            compactionLock.unlock();
        }
    }

    private record Move(byte[] key, KeyDir.Location from, KeyDir.Location to) {}

    private void writeBase(List<Integer> sources, int covered) throws IOException {
        int newId = -covered;
        Path tmp = dir.resolve(path(newId).getFileName() + ".tmp");
        Files.deleteIfExists(tmp);
        List<Move> moves = new ArrayList<>();
        WalRecord[] last = new WalRecord[1];
        long[] lastCopied = {-1};

        try (WalSegment out = WalSegment.open(tmp, false)) {
            for (int source : sources) {
                segments.get(source).scan((r, offset) -> {
                    last[0] = r;
                    KeyDir.Location at = keyDir.get(r.key());
                    long valueAt = offset + WalRecord.HEADER_SIZE + r.key().length;
                    // Tombstones are never in the index, so they are dropped here
                    if (at == null || at.fileId() != source || at.valueOffset() != valueAt) {
                        return;
                    }
                    long newOffset = copy(out, r);
                    lastCopied[0] = r.lsn();
                    moves.add(new Move(r.key(), at, new KeyDir.Location(newId,
                            newOffset + WalRecord.HEADER_SIZE + r.key().length,
                            at.valueSize(), at.timestamp())));
                });
            }
            // Keep the newest record even if dead, so LSNs never go backwards after a restart
            if (last[0] != null && last[0].lsn() != lastCopied[0]) {
                copy(out, last[0]);
            }
            out.sync();
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }

        // Records we skipped were superseded by newer ones: those must be durable first
        writeLock.lock();
        try {
            segments.get(activeId).sync();
        } finally {
            writeLock.unlock();
        }

        Files.move(tmp, path(newId), StandardCopyOption.ATOMIC_MOVE); // the commit point
        syncDirectory();
        openSegment(newId);
        if (last[0] != null) {
            compactedLsn = last[0].lsn(); // set before baseId: readers check it after
        }
        for (Move m : moves) {
            keyDir.replace(m.key(), m.from(), m.to()); // fails harmlessly if overwritten
        }
        baseId = newId;
    }

    private static long copy(WalSegment out, WalRecord record) {
        try {
            return out.append(record);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The write lock waits out any reader still using an old location. */
    private void retire(List<Integer> sources) throws IOException {
        lifecycle.writeLock().lock();
        try {
            if (closed) {
                return; // close() already closed them; the next open() deletes them
            }
            for (int id : sources) {
                segments.remove(id).close();
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
        for (int id : sources) {
            Files.delete(path(id));
        }
    }

    // ==== Replication: what the leader reads and the follower applies ====

    /** The LSN of the newest record, or 0 if nothing was ever written. */
    public long lastLsn() {
        return nextLsn - 1;
    }

    /**
     * Stores records from the leader with one sync, keeping their LSNs. They must be in LSN
     * order. Already-applied LSNs are ignored.
     */
    public void applyReplicated(List<WalRecord> records) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            writeLock.lock();
            try {
                long from = nextLsn;
                appendAll(records.stream().filter(r -> r.lsn() >= from).toList());
            } finally {
                writeLock.unlock();
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /** Waits until there is a record newer than lsn, or the timeout passes. */
    public void awaitAfter(long lsn, Duration timeout) throws InterruptedException {
        writeLock.lock();
        try {
            long nanos = timeout.toNanos();
            while (nextLsn - 1 <= lsn && nanos > 0) {
                nanos = appended.awaitNanos(nanos);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public LogReader readerAfter(long lsn) {
        return new LogReader(lsn);
    }

    /** reset means: discard everything you have before applying this record. */
    public record Entry(boolean reset, WalRecord record) {}

    /** Walks the log in LSN order, remembering its position. Use from one thread. */
    public final class LogReader {
        private long after;
        private int fileId; // 0 = not positioned yet
        private long offset;
        private boolean reset;

        private LogReader(long after) {
            this.after = after;
        }

        /** The next record, or null if the reader has caught up. */
        public Entry next() throws IOException {
            lifecycle.readLock().lock();
            try {
                checkOpen();
                while (true) {
                    WalSegment segment = fileId == 0 ? null : segments.get(fileId);
                    if (segment == null) {
                        seek(); // first call, or compaction removed our file
                        continue;
                    }
                    int active;
                    writeLock.lock(); // read before the segment, so a rotation can't hide records
                    try {
                        active = activeId;
                    } finally {
                        writeLock.unlock();
                    }
                    WalRecord record = segment.readAt(offset);
                    if (record == null) {
                        if (fileId == active) {
                            return null;
                        }
                        fileId = fileId < 0 ? -fileId + 1 : fileId + 1;
                        offset = 0;
                        continue;
                    }
                    offset += record.sizeInBytes();
                    if (record.lsn() <= after) {
                        continue;
                    }
                    after = record.lsn();
                    Entry entry = new Entry(reset, record);
                    reset = false;
                    return entry;
                }
            } finally {
                lifecycle.readLock().unlock();
            }
        }

        private void seek() {
            int base = baseId;
            long compacted = compactedLsn;
            if (after > 0 && after < compacted) {
                reset = true; // deletes we never saw may be gone: start over
                after = 0;
            }
            if (base != 0 && after < compacted) {
                fileId = base;
            } else {
                fileId = 1 - base; // the first segment the base does not cover
            }
            offset = 0;
        }
    }

    /**
     * Deletes all data, so a follower can copy the leader from the start. Newest files go
     * first: after a crash partway, what is left is still an unbroken prefix of history.
     */
    public void reset() throws IOException {
        compactionLock.lock();
        try {
            lifecycle.writeLock().lock();
            try {
                checkOpen();
                for (WalSegment segment : segments.values()) {
                    segment.close();
                }
                List<Integer> newestFirst = segments.keySet().stream()
                        .sorted((a, b) -> Integer.compare(Math.abs(b), Math.abs(a)))
                        .toList();
                segments.clear();
                for (int id : newestFirst) {
                    Files.delete(path(id));
                    syncDirectory();
                }
                keyDir.clear();
                writeLock.lock();
                try {
                    baseId = 0;
                    compactedLsn = 0;
                    nextLsn = 1;
                    activeId = 1;
                    activeSize = 0;
                    openSegment(activeId);
                } finally {
                    writeLock.unlock();
                }
            } finally {
                lifecycle.writeLock().unlock();
            }
        } finally {
            compactionLock.unlock();
        }
    }

    // ==== Files and lifecycle ====

    private WalSegment openSegment(int id) throws IOException {
        boolean isNew = Files.notExists(path(id));
        WalSegment segment = WalSegment.open(path(id), syncEveryWrite);
        segments.put(id, segment);
        if (isNew) {
            syncDirectory();
        }
        return segment;
    }

    /** Makes a new file's directory entry durable. Windows cannot open a directory this way. */
    private void syncDirectory() throws IOException {
        if (System.getProperty("os.name").startsWith("Windows")) {
            return;
        }
        try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private Path path(int id) {
        return dir.resolve(String.format("%010d.%s", Math.abs(id), id > 0 ? "wal" : "base"));
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }

    @Override
    public void close() throws IOException {
        lifecycle.writeLock().lock();
        try {
            closed = true;
            for (WalSegment segment : segments.values()) {
                segment.close();
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
    }
}
