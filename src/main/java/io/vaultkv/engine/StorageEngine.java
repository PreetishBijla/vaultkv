package io.vaultkv.engine;

import io.vaultkv.index.KeyDir;
import io.vaultkv.wal.Op;
import io.vaultkv.wal.WalRecord;
import io.vaultkv.wal.WalSegment;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

public final class StorageEngine implements AutoCloseable {

    private final Path dir;
    private final long maxSegmentBytes;
    private final boolean syncEveryWrite;
    private final KeyDir keyDir = new KeyDir();
    private final Map<Integer, WalSegment> segments = new ConcurrentHashMap<>();

    // Shared by get/put/delete; exclusive for close (and later, removing compacted segments)
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    // One writer at a time, so index order always matches log order
    private final ReentrantLock writeLock = new ReentrantLock();

    private int activeId;    // guarded by writeLock
    private long activeSize; // guarded by writeLock
    private long nextLsn = 1; // guarded by writeLock
    private boolean closed;  // guarded by lifecycle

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
        List<Integer> ids;
        try (Stream<Path> files = Files.list(dir)) {
            ids = files.map(p -> p.getFileName().toString())
                    .filter(n -> n.matches("\\d+\\.wal"))
                    .map(n -> Integer.parseInt(n.substring(0, n.length() - 4)))
                    .sorted()
                    .toList();
        }
        for (int i = 0; i < ids.size(); i++) { // oldest first, so later records win
            int id = ids.get(i);
            WalSegment segment = openSegment(id);
            if (i < ids.size() - 1) {
                segment.scan((r, offset) -> apply(id, offset, r));
            } else {
                segment.recover((r, offset) -> apply(id, offset, r));
            }
        }
        if (ids.isEmpty()) {
            openSegment(1);
            activeId = 1;
        } else {
            activeId = ids.getLast();
        }
        activeSize = Files.size(path(activeId));
    }

    public void put(byte[] key, byte[] value) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            writeLock.lock();
            try {
                write(Op.PUT, key, value);
            } finally {
                writeLock.unlock();
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /** Returns false, and writes nothing, if the key does not exist. */
    public boolean delete(byte[] key) throws IOException {
        lifecycle.readLock().lock();
        try {
            checkOpen();
            writeLock.lock();
            try {
                if (keyDir.get(key) == null) {
                    return false;
                }
                write(Op.DELETE, key, new byte[0]);
                return true;
            } finally {
                writeLock.unlock();
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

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

    private void write(Op op, byte[] key, byte[] value) throws IOException {
        WalRecord record =
                new WalRecord(nextLsn, System.currentTimeMillis(), op, key, value);
        if (activeSize > 0 && activeSize + record.sizeInBytes() > maxSegmentBytes) {
            rotate();
        }
        long offset = segments.get(activeId).append(record);
        activeSize = offset + record.sizeInBytes();
        apply(activeId, offset, record); // visible to readers only after the append succeeds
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
        return dir.resolve(String.format("%010d.wal", id));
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
