package io.vaultkv.bench;

import io.vaultkv.engine.StorageEngine;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Operations per second of the storage engine itself (no gRPC), with 100-byte values
 * and 10,000 keys. The number of iterations is set in build.gradle.kts.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(time = 2)
@Measurement(time = 2)
public class StorageBenchmark {

    private static final int KEYS = 10_000;
    private static final byte[] VALUE = new byte[100];

    /** An engine preloaded with every key, in a temporary directory. */
    public abstract static class Store {
        Path dir;
        StorageEngine engine;

        void open(boolean sync) throws IOException {
            dir = Files.createTempDirectory("vaultkv-bench");
            // Preload without syncing, then reopen with the setting being measured
            try (StorageEngine load = StorageEngine.open(dir, 64 * 1024 * 1024, false)) {
                for (int i = 0; i < KEYS; i++) {
                    load.put(key(i), VALUE);
                }
            }
            engine = StorageEngine.open(dir, 64 * 1024 * 1024, sync);
        }

        @TearDown(Level.Trial)
        public void delete() throws IOException {
            engine.close();
            try (Stream<Path> files = Files.walk(dir)) {
                for (Path p : files.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(p);
                }
            }
        }
    }

    @State(Scope.Benchmark)
    public static class Reads extends Store {
        @Setup(Level.Trial)
        public void setup() throws IOException {
            open(false);
        }
    }

    @State(Scope.Benchmark)
    public static class Writes extends Store {
        @Param({"true", "false"})
        boolean sync; // fdatasync on every write, or leave it to the operating system

        @Setup(Level.Trial)
        public void setup() throws IOException {
            open(sync);
        }
    }

    @Benchmark
    public Object get1Thread(Reads store) throws IOException {
        return store.engine.get(randomKey());
    }

    @Benchmark
    @Threads(8)
    public Object get8Threads(Reads store) throws IOException {
        return store.engine.get(randomKey());
    }

    @Benchmark
    public void put1Thread(Writes store) throws IOException {
        store.engine.put(randomKey(), VALUE);
    }

    @Benchmark
    @Threads(8)
    public void put8Threads(Writes store) throws IOException {
        store.engine.put(randomKey(), VALUE);
    }

    private static byte[] randomKey() {
        return key(ThreadLocalRandom.current().nextInt(KEYS));
    }

    private static byte[] key(int i) {
        return ("key-" + i).getBytes();
    }
}
