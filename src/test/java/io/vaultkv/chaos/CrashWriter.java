package io.vaultkv.chaos;

import io.vaultkv.engine.StorageEngine;
import java.nio.file.Path;

/** Runs in its own JVM so the test can kill it. Usage: CrashWriter dataDir firstOp */
public final class CrashWriter {

    static final int KEYS = 50;
    static final long SEGMENT_BYTES = 4096; // tiny, so kills also land in rotation and compaction

    public static void main(String[] args) throws Exception {
        try (StorageEngine engine = StorageEngine.open(Path.of(args[0]), SEGMENT_BYTES, true)) {
            for (int op = Integer.parseInt(args[1]); ; op++) {
                if (isDelete(op)) {
                    engine.delete(key(op).getBytes());
                } else {
                    engine.put(key(op).getBytes(), value(op).getBytes());
                }
                System.out.println(op); // the acknowledgement: only after the write returned
                if (op % 200 == 199) {
                    engine.compact();
                }
            }
        }
    }

    // Each operation depends only on its number, so the test can work out the expected data
    static boolean isDelete(int op) {
        return op % 7 == 3;
    }

    static String key(int op) {
        return "k" + (isDelete(op) ? op / 2 : op) % KEYS;
    }

    static String value(int op) {
        return "v" + op;
    }
}
