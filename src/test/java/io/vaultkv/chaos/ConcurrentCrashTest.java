package io.vaultkv.chaos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vaultkv.engine.StorageEngine;
import java.io.BufferedReader;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Tag("chaos")
class ConcurrentCrashTest {

    private static final int ROUNDS = 20;

    @TempDir
    Path dir;

    @Test
    @Timeout(180)
    void noAcknowledgedWriteIsLostFromABatch() throws Exception {
        Random random = new Random();
        int[] acknowledged = new int[ConcurrentWriter.THREADS];

        for (int round = 0; round < ROUNDS; round++) {
            Process writer = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-cp", System.getProperty("java.class.path"),
                            ConcurrentWriter.class.getName(), dir.toString())
                    .redirectError(ProcessBuilder.Redirect.INHERIT)
                    .start();
            int killAfter = 1 + random.nextInt(600);
            int seen = 0;
            try (BufferedReader out = writer.inputReader()) {
                String line;
                while ((line = out.readLine()) != null) {
                    String[] ack = line.split(" ");
                    if (ack.length != 2) {
                        continue; // a line cut short by the kill
                    }
                    int thread = Integer.parseInt(ack[0]);
                    acknowledged[thread] =
                            Math.max(acknowledged[thread], Integer.parseInt(ack[1]));
                    if (++seen == killAfter) {
                        writer.toHandle().destroyForcibly();
                    }
                }
            } finally {
                writer.destroyForcibly();
                assertTrue(writer.waitFor(10, TimeUnit.SECONDS), "writer did not die");
            }
            assertTrue(seen >= killAfter, "writer stopped by itself; see its error above");

            try (StorageEngine engine = StorageEngine.open(dir, 4096, true)) {
                for (int t = 0; t < ConcurrentWriter.THREADS; t++) {
                    int stored = engine.get(("t" + t).getBytes())
                            .map(v -> Integer.parseInt(new String(v))).orElse(0);
                    // Newer than acknowledged is fine: that write was in flight at the kill
                    assertTrue(stored >= acknowledged[t], "round " + round + ", thread " + t
                            + ": stored " + stored + ", acknowledged " + acknowledged[t]);
                }
            }
        }
    }
}
