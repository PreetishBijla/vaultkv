package io.vaultkv.wal;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.zip.CRC32C;

/**
 * Disk layout, big-endian:
 * [CRC32C 4][LSN 8][Timestamp 8][Op 1][KeySz 4][ValSz 4][Key][Value]
 * The CRC covers every byte after itself, including the two sizes.
 */
public record WalRecord(long lsn, long timestamp, Op op, byte[] key, byte[] value) {

    public static final int HEADER_SIZE = 29;
    public static final int MAX_KEY_SIZE = 64 * 1024;
    public static final int MAX_VALUE_SIZE = 1024 * 1024;

    private static final int CRC_SIZE = 4;

    public WalRecord {
        Objects.requireNonNull(op);
        Objects.requireNonNull(key);
        Objects.requireNonNull(value);
        String problem = sizeProblem(op, key.length, value.length);
        if (problem != null) {
            throw new IllegalArgumentException(problem);
        }
    }

    public int sizeInBytes() {
        return HEADER_SIZE + key.length + value.length;
    }

    /** Returns a buffer ready to be written: position 0, limit at the record's end. */
    public ByteBuffer encode() {
        ByteBuffer buf = ByteBuffer.allocate(sizeInBytes());
        buf.putInt(0) // CRC placeholder
                .putLong(lsn)
                .putLong(timestamp)
                .put(op.code())
                .putInt(key.length)
                .putInt(value.length)
                .put(key)
                .put(value);
        buf.putInt(0, checksum(buf.slice(CRC_SIZE, buf.capacity() - CRC_SIZE)));
        return buf.flip();
    }

    /**
     * Decodes one record starting at in.position(). The position advances only on success,
     * so after a failure it marks the end of the last good record.
     */
    public static WalRecord decode(ByteBuffer in) {
        if (in.remaining() < HEADER_SIZE) {
            throw new CorruptRecordException("incomplete header");
        }
        ByteBuffer buf = in.slice(); // index 0 = record start
        int storedCrc = buf.getInt(0);
        long lsn = buf.getLong(4);
        long timestamp = buf.getLong(12);
        Op op = Op.fromCode(buf.get(20));
        int keySize = buf.getInt(21);
        int valueSize = buf.getInt(25);

        // Validate untrusted sizes BEFORE allocating anything
        String problem = sizeProblem(op, keySize, valueSize);
        if (problem != null) {
            throw new CorruptRecordException(problem);
        }
        int size = HEADER_SIZE + keySize + valueSize; // cannot overflow after the check
        if (size > buf.limit()) {
            throw new CorruptRecordException("incomplete body");
        }
        if (checksum(buf.slice(CRC_SIZE, size - CRC_SIZE)) != storedCrc) {
            throw new CorruptRecordException("checksum mismatch");
        }

        byte[] key = new byte[keySize];
        byte[] value = new byte[valueSize];
        buf.get(HEADER_SIZE, key);
        buf.get(HEADER_SIZE + keySize, value);
        in.position(in.position() + size);
        return new WalRecord(lsn, timestamp, op, key, value);
    }

    private static String sizeProblem(Op op, int keySize, int valueSize) {
        if (keySize < 1 || keySize > MAX_KEY_SIZE) {
            return "bad key size " + keySize;
        }
        if (valueSize < 0 || valueSize > MAX_VALUE_SIZE) {
            return "bad value size " + valueSize;
        }
        if (op == Op.DELETE && valueSize != 0) {
            return "tombstone with a value";
        }
        return null;
    }

    private static int checksum(ByteBuffer bytes) {
        CRC32C crc = new CRC32C();
        crc.update(bytes);
        return (int) crc.getValue();
    }
}
