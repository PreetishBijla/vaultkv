package io.vaultkv.compaction;

import io.vaultkv.engine.StorageEngine;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs compaction periodically. Close this before closing the engine. */
public final class BackgroundCompactor implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BackgroundCompactor.class);

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    public BackgroundCompactor(StorageEngine engine, Duration interval) {
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                engine.compact();
            } catch (Exception e) {
                // An escaping exception would silently cancel all future runs
                log.error("compaction failed", e);
            }
        }, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        scheduler.close(); // waits for a running compaction to finish
    }
}
