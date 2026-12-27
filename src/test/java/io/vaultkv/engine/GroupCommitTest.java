package io.vaultkv.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GroupCommitTest {

    private static final int THREADS = 16;

    @TempDir
    Path dir;

    @Test
    void concurrentWritesSurviveRotationAndRestart() throws Exception {
        // Tiny segments, so batches are split across files
        try (StorageEngine engine = StorageEngine.open(dir, 300, true)) {
            inParallel(t -> {
                for (int i = 0; i < 50; i++) {
                    engine.put(bytes(t + "-" + i), bytes("v" + i));
                }
                return null;
            });
            assertEquals(THREADS * 50, engine.lastLsn()); // no gaps and no duplicates
        }
        try (StorageEngine engine = StorageEngine.open(dir, 300, true)) {
            assertEquals(THREADS * 50, engine.keyCount());
            for (int t = 0; t < THREADS; t++) {
                assertEquals("v49", new String(engine.get(bytes(t + "-49")).orElseThrow()));
            }
        }
    }

    @Test
    void onlyOneOfManyConcurrentDeletesSucceeds() throws Exception {
        try (StorageEngine engine = StorageEngine.open(dir, 4096, true)) {
            for (int round = 0; round < 50; round++) {
                engine.put(bytes("k"), bytes("v"));
                long before = engine.lastLsn();
                List<Boolean> results = inParallel(t -> engine.delete(bytes("k")));
                assertEquals(1, results.stream().filter(r -> r).count());
                assertEquals(before + 1, engine.lastLsn()); // one delete marker, not many
            }
        }
    }

    @Test
    void oversizedValueFailsOnItsOwn() throws IOException {
        try (StorageEngine engine = StorageEngine.open(dir, 4096, true)) {
            assertThrows(IllegalArgumentException.class,
                    () -> engine.put(bytes("k"), new byte[2 * 1024 * 1024]));
            engine.put(bytes("k"), bytes("v"));
            assertEquals(1, engine.lastLsn());
        }
    }

    private interface Task<T> {
        T run(int thread) throws Exception;
    }

    private static <T> List<T> inParallel(Task<T> task) throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<T>> calls = new ArrayList<>();
            for (int t = 0; t < THREADS; t++) {
                int thread = t;
                calls.add(() -> task.run(thread));
            }
            List<T> results = new ArrayList<>();
            for (Future<T> future : pool.invokeAll(calls)) {
                results.add(future.get());
            }
            return results;
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes();
    }
}
