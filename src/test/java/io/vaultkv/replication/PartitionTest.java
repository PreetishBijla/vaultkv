package io.vaultkv.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.vaultkv.engine.StorageEngine;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class PartitionTest {

    @TempDir
    Path dir;

    /**
     * A partition drops data without closing anything. The follower only receives, so
     * it has to probe the connection to find out that it is dead.
     */
    @Test
    @Timeout(90)
    void followerRecoversFromASilentlyDeadConnection() throws Exception {
        try (StorageEngine leader = StorageEngine.open(dir.resolve("leader"), 4096, false);
                StorageEngine follower = StorageEngine.open(dir.resolve("follower"), 4096, false)) {
            ReplicationService service = new ReplicationService(leader);
            Server server = ServerBuilder.forPort(0).addService(service).build().start();
            try (BlackholeProxy proxy = new BlackholeProxy(server.getPort())) {
                Replicator replicator = new Replicator(follower, "localhost:" + proxy.port());
                try {
                    leader.put("before".getBytes(), "1".getBytes());
                    awaitSame(leader, follower);

                    proxy.partition();
                    leader.put("during".getBytes(), "2".getBytes());
                    Thread.sleep(500);
                    assertEquals(1, follower.lastLsn()); // really cut off

                    proxy.heal(); // new connections work; the old one stays dead
                    awaitSame(leader, follower);
                } finally {
                    replicator.close();
                }
            } finally {
                service.close();
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void awaitSame(StorageEngine leader, StorageEngine follower)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (follower.lastLsn() != leader.lastLsn()) {
            assertTrue(System.nanoTime() < deadline, "follower did not catch up");
            Thread.sleep(50);
        }
    }

    /** Forwards TCP connections, and can silently swallow everything on the open ones. */
    private static final class BlackholeProxy implements AutoCloseable {

        private final ServerSocket listener =
                new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final List<Link> links = new CopyOnWriteArrayList<>();
        private volatile boolean partitioned;

        BlackholeProxy(int target) throws IOException {
            Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        Socket in = listener.accept();
                        if (partitioned) {
                            in.close();
                            continue;
                        }
                        Link link = new Link(in, new Socket(InetAddress.getLoopbackAddress(), target));
                        links.add(link);
                        link.pipe(link.in, link.out);
                        link.pipe(link.out, link.in);
                    }
                } catch (IOException e) {
                    // closed
                }
            });
        }

        int port() {
            return listener.getLocalPort();
        }

        void partition() {
            partitioned = true;
            links.forEach(link -> link.dead = true);
        }

        void heal() {
            partitioned = false;
        }

        @Override
        public void close() throws IOException {
            listener.close();
            for (Link link : links) {
                link.in.close();
                link.out.close();
            }
        }

        private static final class Link {
            final Socket in;
            final Socket out;
            volatile boolean dead;

            Link(Socket in, Socket out) {
                this.in = in;
                this.out = out;
            }

            void pipe(Socket from, Socket to) {
                Thread.ofVirtual().start(() -> {
                    try {
                        byte[] buffer = new byte[8192];
                        for (int n; (n = from.getInputStream().read(buffer)) >= 0; ) {
                            if (!dead) {
                                to.getOutputStream().write(buffer, 0, n);
                            }
                        }
                    } catch (IOException e) {
                        // closed
                    }
                });
            }
        }
    }
}
