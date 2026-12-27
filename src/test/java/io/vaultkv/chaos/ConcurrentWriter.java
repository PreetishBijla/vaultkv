package io.vaultkv.chaos;

import io.vaultkv.engine.StorageEngine;
import java.nio.file.Path;

/** Many threads writing at once, so kills land inside group commits. Usage: dataDir */
public final class ConcurrentWriter {

    static final int THREADS = 16;

    public static void main(String[] args) throws Exception {
        StorageEngine engine = StorageEngine.open(Path.of(args[0]), 4096, true);
        for (int t = 0; t < THREADS; t++) {
            byte[] key = ("t" + t).getBytes();
            int thread = t;
            int start = engine.get(key).map(v -> Integer.parseInt(new String(v))).orElse(0);
            new Thread(() -> {
                try {
                    for (int n = start + 1; ; n++) {
                        engine.put(key, Integer.toString(n).getBytes());
                        System.out.println(thread + " " + n); // the acknowledgement
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    System.exit(1);
                }
            }).start();
        }
    }
}
