package io.vaultkv.replication;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.ReplicateRequest;
import io.vaultkv.proto.ReplicationEntry;
import io.vaultkv.proto.ReplicationGrpc;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Leader side: streams the log to each follower, first catching up, then live. */
public final class ReplicationService extends ReplicationGrpc.ReplicationImplBase
        implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReplicationService.class);

    private final StorageEngine engine;
    private final Set<Thread> streams = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    public ReplicationService(StorageEngine engine) {
        this.engine = engine;
    }

    @Override
    public void replicate(ReplicateRequest request, StreamObserver<ReplicationEntry> response) {
        var out = (ServerCallStreamObserver<ReplicationEntry>) response;
        out.setOnCancelHandler(() -> {}); // we poll isCancelled() instead

        // A follower ahead of us means a wrong leader or lost data. Never wipe it silently.
        if (request.getAfterLsn() > engine.lastLsn()) {
            out.onError(Status.FAILED_PRECONDITION
                    .withDescription("follower is at LSN " + request.getAfterLsn()
                            + " but the leader is only at " + engine.lastLsn())
                    .asRuntimeException());
            return;
        }
        Thread stream = Thread.ofVirtual().unstarted(() -> send(request.getAfterLsn(), out));
        streams.add(stream);
        stream.start();
    }

    private void send(long after, ServerCallStreamObserver<ReplicationEntry> out) {
        try {
            StorageEngine.LogReader reader = engine.readerAfter(after);
            long sent = after;
            while (!closed && !out.isCancelled()) {
                if (!out.isReady()) { // slow follower: don't pile records up in memory
                    Thread.sleep(5);
                    continue;
                }
                StorageEngine.Entry entry = reader.next();
                if (entry == null) {
                    engine.awaitAfter(sent, Duration.ofMillis(200));
                    continue;
                }
                sent = entry.record().lsn();
                out.onNext(ReplicationEntry.newBuilder()
                        .setReset(entry.reset())
                        .setRecord(ByteString.copyFrom(entry.record().encode()))
                        .build());
            }
            if (!out.isCancelled()) {
                out.onError(Status.UNAVAILABLE.withDescription("leader stopping")
                        .asRuntimeException());
            }
        } catch (Exception e) {
            log.error("replication stream failed", e);
            out.onError(Status.INTERNAL.withDescription("replication error").asRuntimeException());
        } finally {
            streams.remove(Thread.currentThread());
        }
    }

    public int followerCount() {
        return streams.size();
    }

    /** Call before closing the engine. */
    @Override
    public void close() throws InterruptedException {
        closed = true;
        for (Thread stream : streams) {
            stream.join();
        }
    }
}
