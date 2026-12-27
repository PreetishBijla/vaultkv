package io.vaultkv.replication;

import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.ReplicateRequest;
import io.vaultkv.proto.ReplicationEntry;
import io.vaultkv.proto.ReplicationGrpc;
import io.vaultkv.wal.WalRecord;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Follower side: pulls the log from the leader, reconnecting whenever the stream drops. */
public final class Replicator implements AutoCloseable {

    private static final int MAX_BATCH = 128;

    private static final Logger log = LoggerFactory.getLogger(Replicator.class);

    private final StorageEngine engine;
    private final ManagedChannel channel;
    private final CountDownLatch stop = new CountDownLatch(1);
    private final Thread thread;

    public Replicator(StorageEngine engine, String leader) {
        this.engine = engine;
        this.channel = ManagedChannelBuilder.forTarget(leader)
                .usePlaintext()
                // A partition can kill a connection without closing it. We only receive,
                // so without pings we would wait on it forever
                .keepAliveTime(10, TimeUnit.SECONDS)
                .keepAliveTimeout(5, TimeUnit.SECONDS)
                .build();
        this.thread = Thread.ofVirtual().start(this::run);
    }

    private void run() {
        var stub = ReplicationGrpc.newBlockingStub(channel);
        try {
            do {
                try {
                    follow(stub);
                } catch (InterruptedException e) {
                    throw e;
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

    /**
     * Runs one stream until it ends. A second thread receives entries while this one is
     * syncing, so the next batch holds everything that arrived in the meantime.
     */
    private void follow(ReplicationGrpc.ReplicationBlockingStub stub) throws Exception {
        var request = ReplicateRequest.newBuilder().setAfterLsn(engine.lastLsn()).build();
        BlockingQueue<ReplicationEntry> inbox = new ArrayBlockingQueue<>(MAX_BATCH);
        AtomicReference<Exception> failure = new AtomicReference<>();
        Context.CancellableContext stream = Context.current().withCancellation();
        Thread receiver = Thread.ofVirtual().start(stream.wrap(() -> {
            try {
                Iterator<ReplicationEntry> entries = stub.replicate(request);
                while (entries.hasNext()) {
                    inbox.put(entries.next()); // blocks when full, which slows the leader
                }
            } catch (Exception e) {
                failure.set(e);
            }
        }));
        try {
            while (stop.getCount() > 0) {
                ReplicationEntry first = inbox.poll(100, TimeUnit.MILLISECONDS);
                if (first != null) {
                    List<ReplicationEntry> batch = new ArrayList<>(List.of(first));
                    inbox.drainTo(batch);
                    apply(batch);
                } else if (!receiver.isAlive() && inbox.isEmpty()) {
                    break;
                }
            }
        } finally {
            stream.cancel(null);
            receiver.interrupt(); // safe: this thread does no file I/O
            receiver.join();
        }
        if (failure.get() != null) {
            throw failure.get();
        }
    }

    private void apply(List<ReplicationEntry> entries) throws java.io.IOException {
        List<WalRecord> records = new ArrayList<>(entries.size());
        for (ReplicationEntry entry : entries) {
            WalRecord record = WalRecord.decode(entry.getRecord().asReadOnlyByteBuffer());
            if (entry.getReset()) {
                log.warn("too far behind the leader's compaction: copying all data again");
                records.clear(); // the reset would wipe them anyway
                engine.reset();
            }
            records.add(record);
        }
        engine.applyReplicated(records);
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
