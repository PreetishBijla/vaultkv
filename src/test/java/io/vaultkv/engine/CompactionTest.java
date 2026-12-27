package io.vaultkv.engine;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompactionTest {

    @TempDir
    Path dir;

    private static byte[] b(String s) {
        return s.getBytes();
    }

    private StorageEngine open() throws IOException {
        return StorageEngine.open(dir, 200, false);
    }

    private List<Path> files() throws IOException {
        try (Stream<Path> s = Files.list(dir)) {
            return s.toList();
        }
    }

    private long diskBytes() throws IOException {
        long total = 0;
        for (Path p : files()) {
            total += Files.size(p);
        }
        return total;
    }

    @Test
    void reclaimsSpaceAndKeepsLatestValues() throws IOException {
        try (StorageEngine engine = open()) {
            for (int i = 0; i < 100; i++) {
                engine.put(b("k" + i % 3), b("v" + i));
            }
            long before = diskBytes();
            assertTrue(engine.compact());
            assertTrue(diskBytes() < before / 5);
            assertArrayEquals(b("v99"), engine.get(b("k0")).orElseThrow());
            assertFalse(engine.compact()); // nothing newly sealed
        }
        try (StorageEngine engine = open()) {
            assertArrayEquals(b("v97"), engine.get(b("k1")).orElseThrow());
            assertArrayEquals(b("v98"), engine.get(b("k2")).orElseThrow());
        }
    }

    @Test
    void writesDuringCompactionWin() throws Exception {
        try (StorageEngine engine = open()) {
            Thread writer = Thread.ofVirtual().start(() -> {
                try {
                    for (int i = 0; i < 2000; i++) {
                        engine.put(b("k" + i % 10), b("v" + i));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            while (writer.isAlive()) {
                engine.compact();
                engine.get(b("k0"));
            }
            writer.join();
            engine.compact();
            for (int i = 1990; i < 2000; i++) {
                assertArrayEquals(b("v" + i), engine.get(b("k" + i % 10)).orElseThrow());
            }
        }
        try (StorageEngine engine = open()) {
            for (int i = 1990; i < 2000; i++) {
                assertArrayEquals(b("v" + i), engine.get(b("k" + i % 10)).orElseThrow());
            }
        }
    }

    @Test
    void crashBeforeOldFilesAreDeletedDoesNotResurrectKeys(@TempDir Path backup)
            throws IOException {
        try (StorageEngine engine = open()) {
            engine.put(b("gone"), b("v"));
            for (int i = 0; i < 10; i++) {
                engine.put(b("filler"), b("value" + i));
            }
            engine.delete(b("gone"));
            for (int i = 0; i < 10; i++) {
                engine.put(b("filler"), b("value" + i));
            }
            for (Path p : files()) {
                Files.copy(p, backup.resolve(p.getFileName()));
            }
            engine.compact();
        }
        // Put the deleted files back, as if we crashed right after the rename
        try (Stream<Path> old = Files.list(backup)) {
            for (Path p : old.toList()) {
                Path target = dir.resolve(p.getFileName());
                if (Files.notExists(target)) {
                    Files.copy(p, target);
                }
            }
        }
        Files.write(dir.resolve("0000000099.base.tmp"), new byte[] {1, 2, 3});
        try (StorageEngine engine = open()) {
            assertTrue(engine.get(b("gone")).isEmpty());
            assertArrayEquals(b("value9"), engine.get(b("filler")).orElseThrow());
        }
        assertFalse(Files.exists(dir.resolve("0000000099.base.tmp")));
    }
}
