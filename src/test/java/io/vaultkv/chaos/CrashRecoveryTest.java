package io.vaultkv.chaos;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vaultkv.engine.StorageEngine;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Tag("chaos")
class CrashRecoveryTest {

    private static final int ROUNDS = 20;

    @TempDir
    Path dir;

    @Test
    @Timeout(180)
    void noAcknowledgedWriteIsLostWhenTheProcessIsKilled() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int acknowledged = 0; // operations 0 .. acknowledged-1 were confirmed

        for (int round = 0; round < ROUNDS; round++) {
            acknowledged = writeUntilKilled(acknowledged, 1 + random.nextInt(600));

            try (StorageEngine engine =
                    StorageEngine.open(dir, CrashWriter.SEGMENT_BYTES, true)) {
                Map<String, String> actual = read(engine);
                // The write in flight at the kill may or may not have reached disk
                assertTrue(actual.equals(expected(acknowledged))
                                || actual.equals(expected(acknowledged + 1)),
                        "data lost or wrong: round " + round + ", seed " + seed
                                + ", acknowledged " + acknowledged);
            }
        }
        System.out.println(ROUNDS + " kills, " + acknowledged + " acknowledged writes, none lost");
    }

    /** Returns the total number of acknowledged operations. */
    private int writeUntilKilled(int firstOp, int acksBeforeKill)
            throws IOException, InterruptedException {
        Process writer = new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp", System.getProperty("java.class.path"),
                        CrashWriter.class.getName(), dir.toString(), Integer.toString(firstOp))
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        int acknowledged = firstOp;
        int seen = 0;
        try (BufferedReader out = writer.inputReader()) {
            String line;
            while ((line = out.readLine()) != null) {
                acknowledged = Integer.parseInt(line) + 1;
                if (++seen == acksBeforeKill) {
                    // SIGKILL on Linux, TerminateProcess on Windows: no cleanup code runs.
                    // Via the handle, so acknowledgements still in the pipe stay readable.
                    writer.toHandle().destroyForcibly();
                }
            }
        } finally {
            writer.destroyForcibly();
            assertTrue(writer.waitFor(10, TimeUnit.SECONDS), "writer did not die");
        }
        assertTrue(seen >= acksBeforeKill, "writer stopped by itself; see its error above");
        return acknowledged;
    }

    private static Map<String, String> expected(int operations) {
        Map<String, String> data = new HashMap<>();
        for (int op = 0; op < operations; op++) {
            if (CrashWriter.isDelete(op)) {
                data.remove(CrashWriter.key(op));
            } else {
                data.put(CrashWriter.key(op), CrashWriter.value(op));
            }
        }
        return data;
    }

    private static Map<String, String> read(StorageEngine engine) throws IOException {
        Map<String, String> data = new HashMap<>();
        for (int i = 0; i < CrashWriter.KEYS; i++) {
            String key = "k" + i;
            engine.get(key.getBytes()).ifPresent(v -> data.put(key, new String(v)));
        }
        return data;
    }
}
