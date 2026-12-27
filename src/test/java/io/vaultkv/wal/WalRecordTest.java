package io.vaultkv.wal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

class WalRecordTest {

    private static final WalRecord PUT =
            new WalRecord(7, 1000, Op.PUT, "k1".getBytes(), "hello".getBytes());

    @Test
    void roundTrips() {
        ByteBuffer buf = PUT.encode();
        assertEquals(29 + 2 + 5, buf.remaining());

        WalRecord out = WalRecord.decode(buf);
        assertEquals(7, out.lsn());
        assertEquals(1000, out.timestamp());
        assertEquals(Op.PUT, out.op());
        assertArrayEquals(PUT.key(), out.key());
        assertArrayEquals(PUT.value(), out.value());
        assertEquals(0, buf.remaining());
    }

    @Test
    void detectsAnyFlippedByte() {
        for (int i = 0; i < PUT.sizeInBytes(); i++) {
            ByteBuffer buf = PUT.encode();
            buf.put(i, (byte) (buf.get(i) ^ 0xFF));
            assertThrows(CorruptRecordException.class, () -> WalRecord.decode(buf), "byte " + i);
        }
    }

    @Test
    void detectsEveryTornWrite() {
        for (int length = 0; length < PUT.sizeInBytes(); length++) {
            ByteBuffer buf = PUT.encode().limit(length);
            assertThrows(CorruptRecordException.class, () -> WalRecord.decode(buf));
            assertEquals(0, buf.position());
        }
    }

    @Test
    void rejectsHugeValueSize() {
        ByteBuffer buf = PUT.encode().putInt(25, Integer.MAX_VALUE);
        assertThrows(CorruptRecordException.class, () -> WalRecord.decode(buf));
    }

    @Test
    void rejectsZeroFilledTail() {
        ByteBuffer zeros = ByteBuffer.allocate(64);
        assertThrows(CorruptRecordException.class, () -> WalRecord.decode(zeros));
    }
}
