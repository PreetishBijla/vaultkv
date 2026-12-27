package io.vaultkv.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.KeyValueGrpc;
import io.vaultkv.proto.PutRequest;
import io.vaultkv.server.KeyValueService;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplicationTest {

    @TempDir
    Path dir;

    private StorageEngine leader;
    private StorageEngine follower;
    private ReplicationService service;
    private Server server;

    @BeforeEach
    void start() throws IOException {
        // Tiny segments, so the tests cross many rotations
        leader = StorageEngine.open(dir.resolve("leader"), 200, false);
        follower = StorageEngine.open(dir.resolve("follower"), 200, false);
        service = new ReplicationService(leader);
        server = ServerBuilder.forPort(0).addService(service).build().start();
    }

    @AfterEach
    void stop() throws Exception {
        service.close();
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        follower.close();
        leader.close();
    }

    private Replicator follow() {
        return new Replicator(follower, "localhost:" + server.getPort());
    }

    @Test
    void catchesUpThenTailsLiveWrites() throws Exception {
        write(0, 50);
        try (Replicator r = follow()) {
            awaitSame();
            write(50, 100);
            leader.delete(bytes("k7"));
            awaitSame();
        }
        assertSameData(100);
    }

    @Test
    void resumesAfterBeingOffline() throws Exception {
        write(0, 20);
        try (Replicator r = follow()) {
            awaitSame();
        }
        write(20, 40);
        leader.delete(bytes("k3"));
        follower.close();
        follower = StorageEngine.open(dir.resolve("follower"), 200, false);
        try (Replicator r = follow()) {
            awaitSame();
        }
        assertSameData(40);
    }

    @Test
    void deletedKeyStaysDeletedAfterLeaderCompacts() throws Exception {
        write(0, 20);
        try (Replicator r = follow()) {
            awaitSame();
        }
        leader.delete(bytes("k3")); // the follower never sees this marker
        write(20, 40);
        assertTrue(leader.compact());
        try (Replicator r = follow()) {
            awaitSame();
        }
        assertSameData(40);
        assertTrue(follower.get(bytes("k3")).isEmpty());
    }

    @Test
    void survivesCompactionWhileStreaming() throws Exception {
        try (Replicator r = follow()) {
            for (int i = 0; i < 300; i++) {
                leader.put(bytes("k" + i % 10), bytes("v" + i));
                if (i % 7 == 0) {
                    leader.delete(bytes("k" + i % 3));
                }
                if (i % 25 == 0) {
                    leader.compact();
                }
            }
            awaitSame();
        }
        assertSameData(10);
    }

    @Test
    void followerRejectsWrites() throws Exception {
        Server node = ServerBuilder.forPort(0)
                .addService(new KeyValueService(follower, "localhost:9090"))
                .build()
                .start();
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", node.getPort())
                .usePlaintext()
                .build();
        try {
            StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                    () -> KeyValueGrpc.newBlockingStub(channel).put(PutRequest.newBuilder()
                            .setKey(ByteString.copyFromUtf8("k"))
                            .build()));
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            node.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private void write(int from, int to) throws IOException {
        for (int i = from; i < to; i++) {
            leader.put(bytes("k" + i), bytes("v" + i));
        }
    }

    private void awaitSame() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (follower.lastLsn() != leader.lastLsn()) {
            assertTrue(System.nanoTime() < deadline, "follower did not catch up");
            Thread.sleep(10);
        }
    }

    private void assertSameData(int keys) throws IOException {
        for (int i = 0; i < keys; i++) {
            byte[] key = bytes("k" + i);
            assertEquals(leader.get(key).map(String::new), follower.get(key).map(String::new), "k" + i);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes();
    }
}
