package io.vaultkv.wal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WalSegmentTest {

    @TempDir
    Path dir;

    private static WalRecord record(long lsn) {
        return new WalRecord(lsn, 1000, Op.PUT, ("k" + lsn).getBytes(), "value".getBytes());
    }

    private Path writeThreeRecords() throws IOException {
        Path file = dir.resolve("1.wal");
        try (WalSegment segment = WalSegment.open(file, true)) {
            for (long lsn = 1; lsn <= 3; lsn++) {
                segment.append(record(lsn));
            }
        }
        return file;
    }

    private static List<Long> recoveredLsns(WalSegment segment) throws IOException {
        List<Long> lsns = new ArrayList<>();
        segment.recover((r, offset) -> lsns.add(r.lsn()));
        return lsns;
    }

    @Test
    void readsBackAnAppendedRecord() throws IOException {
        try (WalSegment segment = WalSegment.open(dir.resolve("1.wal"), true)) {
            segment.append(record(1));
            long offset = segment.append(record(2));

            WalRecord out = segment.read(offset, record(2).sizeInBytes());
            assertArrayEquals(record(2).key(), out.key());
        }
    }

    @Test
    void recoversAllRecordsAfterReopen() throws IOException {
        try (WalSegment segment = WalSegment.open(writeThreeRecords(), true)) {
            assertEquals(List.of(1L, 2L, 3L), recoveredLsns(segment));
        }
    }

    @Test
    void truncatesTornTailAndKeepsAppending() throws IOException {
        Path file = writeThreeRecords();
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
            ch.truncate(ch.size() - 3);
        }
        try (WalSegment segment = WalSegment.open(file, true)) {
            assertEquals(List.of(1L, 2L), recoveredLsns(segment));
            assertEquals(2L * record(1).sizeInBytes(), Files.size(file));
            segment.append(record(3));
            assertEquals(List.of(1L, 2L, 3L), recoveredLsns(segment));
        }
    }

    @Test
    void refusesToTruncateMidFileCorruption() throws IOException {
        Path file = writeThreeRecords();
        long before = Files.size(file);
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[] {99}), 10); // damage record 1
        }
        try (WalSegment segment = WalSegment.open(file, true)) {
            assertThrows(CorruptRecordException.class, () -> recoveredLsns(segment));
        }
        assertEquals(before, Files.size(file));
    }
}
