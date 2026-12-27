package io.vaultkv.replication;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.ReplicateRequest;
import io.vaultkv.proto.ReplicationEntry;
import io.vaultkv.proto.ReplicationGrpc;
import io.vaultkv.wal.WalRecord;
import java.util.Iterator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Follower side: pulls the log from the leader, reconnecting whenever the stream drops. */
public final class Replicator implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Replicator.class);

    private final StorageEngine engine;
    private final ManagedChannel channel;
    private final CountDownLatch stop = new CountDownLatch(1);
    private final Thread thread;

    public Replicator(StorageEngine engine, String leader) {
        this.engine = engine;
        this.channel = ManagedChannelBuilder.forTarget(leader).usePlaintext().build();
        this.thread = Thread.ofVirtual().start(this::run);
    }

    private void run() {
        var stub = ReplicationGrpc.newBlockingStub(channel);
        try {
            do {
                try {
                    Iterator<ReplicationEntry> entries = stub.replicate(
                            ReplicateRequest.newBuilder().setAfterLsn(engine.lastLsn()).build());
                    while (stop.getCount() > 0 && entries.hasNext()) {
                        apply(entries.next());
                    }
                } catch (Exception e) {
                    if (stop.getCount() > 0) {
                        log.warn("replication interrupted, retrying: {}", e.getMessage());
                    }
                }
            } while (!stop.await(1, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void apply(ReplicationEntry entry) throws java.io.IOException {
        WalRecord record = WalRecord.decode(entry.getRecord().asReadOnlyByteBuffer());
        if (entry.getReset()) {
            log.warn("too far behind the leader's compaction: copying all data again");
            engine.reset();
        }
        engine.applyReplicated(record);
    }

    /** Stops without interrupting: an interrupt during file I/O would close the file. */
    @Override
    public void close() throws InterruptedException {
        stop.countDown();
        channel.shutdownNow();
        thread.join();
        channel.awaitTermination(5, TimeUnit.SECONDS);
    }
}
