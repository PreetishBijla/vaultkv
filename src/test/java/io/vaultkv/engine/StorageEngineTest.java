package io.vaultkv.engine;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vaultkv.wal.CorruptRecordException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StorageEngineTest {

    @TempDir
    Path dir;

    private static byte[] b(String s) {
        return s.getBytes();
    }

    private StorageEngine open(long maxSegmentBytes) throws IOException {
        return StorageEngine.open(dir, maxSegmentBytes, false);
    }

    @Test
    void putGetOverwriteDelete() throws IOException {
        try (StorageEngine engine = open(1024)) {
            engine.put(b("k"), b("one"));
            engine.put(b("k"), b("two"));
            assertArrayEquals(b("two"), engine.get(b("k")).orElseThrow());

            assertTrue(engine.delete(b("k")));
            assertTrue(engine.get(b("k")).isEmpty());
            assertFalse(engine.delete(b("k")));
        }
    }

    @Test
    void stateSurvivesRestart() throws IOException {
        try (StorageEngine engine = open(1024)) {
            engine.put(b("keep"), b("v"));
            engine.put(b("gone"), b("v"));
            engine.delete(b("gone"));
        }
        try (StorageEngine engine = open(1024)) {
            assertArrayEquals(b("v"), engine.get(b("keep")).orElseThrow());
            assertTrue(engine.get(b("gone")).isEmpty());
        }
    }

    @Test
    void rotatesSegmentsAndReadsAcrossThem() throws IOException {
        try (StorageEngine engine = open(100)) {
            for (int i = 0; i < 20; i++) {
                engine.put(b("k" + i), b("value" + i));
            }
        }
        assertTrue(dir.toFile().list().length > 1);
        try (StorageEngine engine = open(100)) {
            for (int i = 0; i < 20; i++) {
                assertArrayEquals(b("value" + i), engine.get(b("k" + i)).orElseThrow());
            }
        }
    }

    @Test
    void indexAgreesWithLogUnderConcurrentWrites() throws IOException {
        byte[] live;
        try (StorageEngine engine = open(1024)) {
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 500; i++) {
                    String value = "v" + i;
                    pool.submit(() -> {
                        try {
                            engine.put(b("k"), b(value));
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    });
                }
            }
            live = engine.get(b("k")).orElseThrow();
        }
        try (StorageEngine engine = open(1024)) {
            assertArrayEquals(live, engine.get(b("k")).orElseThrow());
        }
    }

    @Test
    void refusesToOpenWithACorruptSealedSegment() throws IOException {
        try (StorageEngine engine = open(50)) {
            engine.put(b("a"), b("value"));
            engine.put(b("b"), b("value"));
        }
        try (FileChannel ch = FileChannel.open(
                dir.resolve("0000000001.wal"), StandardOpenOption.WRITE)) {
            ch.write(ByteBuffer.wrap(new byte[] {99}), 10);
        }
        assertThrows(CorruptRecordException.class, () -> open(50));
    }
}
