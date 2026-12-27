package io.vaultkv.wal;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.ObjLongConsumer;

/**
 * One .wal file. Appends are serialized; reads are positional and need no lock.
 * Call recover() once after opening an existing file, before any append.
 */
public final class WalSegment implements AutoCloseable {

    private final Path path;
    private final FileChannel channel;
    private final boolean syncEveryWrite;
    private final ReentrantLock appendLock = new ReentrantLock();

    private volatile long size; // written under appendLock
    private boolean failed; // guarded by appendLock

    private WalSegment(Path path, FileChannel channel, boolean syncEveryWrite) throws IOException {
        this.path = path;
        this.channel = channel;
        this.syncEveryWrite = syncEveryWrite;
        this.size = channel.size();
    }

    public static WalSegment open(Path path, boolean syncEveryWrite) throws IOException {
        FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        return new WalSegment(path, channel, syncEveryWrite);
    }

    /** Appends a record and returns the offset where it starts. */
    public long append(WalRecord record) throws IOException {
        return appendAll(List.of(record));
    }

    /**
     * Appends the records back to back with a single sync, and returns the offset of the
     * first. None of them is visible to readAt until all of them are written and synced.
     */
    public long appendAll(List<WalRecord> records) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(
                records.stream().mapToInt(WalRecord::sizeInBytes).sum());
        for (WalRecord record : records) {
            buf.put(record.encode());
        }
        buf.flip();
        appendLock.lock();
        try {
            if (failed) {
                throw new IOException("segment unusable after an earlier I/O error: " + path);
            }
            long offset = size;
            try {
                long position = offset;
                while (buf.hasRemaining()) { // one write() may be partial
                    position += channel.write(buf, position);
                }
                if (syncEveryWrite) {
                    channel.force(false); // fdatasync
                }
                size = position;
            } catch (IOException e) {
                failed = true; // after a failed write or sync, disk state is unknown
                throw e;
            }
            return offset;
        } finally {
            appendLock.unlock();
        }
    }

    public WalRecord read(long offset, int length) throws IOException {
        return WalRecord.decode(readFully(offset, length));
    }

    /**
     * The record starting at offset, or null if nothing has been committed there yet.
     * Safe to call while another thread appends.
     */
    public WalRecord readAt(long offset) throws IOException {
        if (offset >= size) {
            return null;
        }
        ByteBuffer header = readFully(offset, WalRecord.HEADER_SIZE);
        int keySize = header.getInt(21);
        int valueSize = header.getInt(25);
        if (keySize < 0 || keySize > WalRecord.MAX_KEY_SIZE
                || valueSize < 0 || valueSize > WalRecord.MAX_VALUE_SIZE) {
            throw new CorruptRecordException("bad sizes at offset " + offset + " in " + path);
        }
        return read(offset, WalRecord.HEADER_SIZE + keySize + valueSize);
    }

    /**
     * Passes every valid record and its offset to the visitor. A torn tail is truncated.
     * Damage followed by newer valid records is not a torn write, so we refuse to discard it.
     * Use only on the newest segment: sealed segments must never be truncated.
     */
    public void recover(ObjLongConsumer<WalRecord> visitor) throws IOException {
        appendLock.lock();
        try {
            ByteBuffer data = readFully(0, Math.toIntExact(channel.size()));
            long lastLsn = Long.MIN_VALUE;
            while (data.hasRemaining()) {
                int offset = data.position();
                WalRecord record;
                try {
                    record = WalRecord.decode(data);
                } catch (CorruptRecordException e) {
                    if (hasValidRecordAfter(data, offset, lastLsn)) {
                        throw new CorruptRecordException(
                                path + " is damaged at offset " + offset + ": " + e.getMessage());
                    }
                    channel.truncate(offset);
                    channel.force(true); // make the new length durable
                    break;
                }
                lastLsn = record.lsn();
                visitor.accept(record, offset);
            }
            size = channel.size();
        } finally {
            appendLock.unlock();
        }
    }

    /**
     * Read-only replay of an immutable file: any bad record is an error, nothing is truncated.
     * Reads in chunks, so memory use does not grow with the file.
     */
    public void scan(ObjLongConsumer<WalRecord> visitor) throws IOException {
        int maxRecord =
                WalRecord.HEADER_SIZE + WalRecord.MAX_KEY_SIZE + WalRecord.MAX_VALUE_SIZE;
        ByteBuffer buf = ByteBuffer.allocate(4 * maxRecord).limit(0);
        long end = channel.size();
        long readPos = 0;
        while (readPos < end || buf.hasRemaining()) {
            if (buf.remaining() < maxRecord && readPos < end) { // refill
                buf.compact();
                while (buf.hasRemaining() && readPos < end) {
                    int n = channel.read(buf, readPos);
                    if (n < 0) {
                        throw new CorruptRecordException("unexpected end of file in " + path);
                    }
                    readPos += n;
                }
                buf.flip();
            }
            long offset = readPos - buf.remaining();
            visitor.accept(WalRecord.decode(buf), offset);
        }
    }

    /** Forces appended data to disk, even when syncEveryWrite is off. */
    public void sync() throws IOException {
        channel.force(false);
    }

    private static boolean hasValidRecordAfter(ByteBuffer data, int badOffset, long lastLsn) {
        for (int i = badOffset + 1; i <= data.limit() - WalRecord.HEADER_SIZE; i++) {
            try {
                if (WalRecord.decode(data.duplicate().position(i)).lsn() > lastLsn) {
                    return true;
                }
            } catch (CorruptRecordException ignored) {
                // not a record boundary
            }
        }
        return false;
    }

    private ByteBuffer readFully(long offset, int length) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(length);
        while (buf.hasRemaining()) {
            if (channel.read(buf, offset + buf.position()) < 0) {
                throw new CorruptRecordException("unexpected end of file in " + path);
            }
        }
        return buf.flip();
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
