package io.vaultkv.server;

import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.vaultkv.compaction.BackgroundCompactor;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.metrics.Metrics;
import io.vaultkv.replication.ReplicationService;
import io.vaultkv.replication.Replicator;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Usage: VaultServer [port] [dataDir] [leaderHost:port]. With a leader, runs as a follower. */
public final class VaultServer {

    private static final Logger log = LoggerFactory.getLogger(VaultServer.class);

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        Path dataDir = Path.of(args.length > 1 ? args[1] : "data");

        String leader = args.length > 2 ? args[2] : null;

        StorageEngine engine = StorageEngine.open(dataDir, 64 * 1024 * 1024, true);
        BackgroundCompactor compactor = new BackgroundCompactor(engine, Duration.ofMinutes(1));
        ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();

        ReplicationService replication = new ReplicationService(engine);
        Replicator replicator = leader == null ? null : new Replicator(engine, leader);

        // Loopback unless told otherwise: there is no authentication or TLS
        String bindSetting = System.getenv("VAULTKV_BIND");
        InetAddress bind = bindSetting == null
                ? InetAddress.getLoopbackAddress()
                : InetAddress.getByName(bindSetting);

        // Each node serves http://localhost:(port + 1000)/metrics
        Metrics metrics = new Metrics(engine, replication,
                new InetSocketAddress(bind, port + 1000));

        Server server = NettyServerBuilder
                .forAddress(new InetSocketAddress(bind, port))
                .executor(requests)
                // Accept the followers' pings, and drop followers that stop answering ours
                .permitKeepAliveTime(5, TimeUnit.SECONDS)
                .keepAliveTime(10, TimeUnit.SECONDS)
                .keepAliveTimeout(5, TimeUnit.SECONDS)
                .addService(ServerInterceptors.intercept(
                        new KeyValueService(engine, leader), metrics.requestTimer()))
                .addService(replication)
                .build()
                .start();
        log.info("VaultKV {} listening on port {}, data in {}",
                leader == null ? "leader" : "follower of " + leader, port, dataDir.toAbsolutePath());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                if (replicator != null) {
                    replicator.close();
                }
                replication.close(); // ends the streams, which would otherwise never finish
                server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                compactor.close();
                requests.close();
                metrics.close();
                engine.close();
            } catch (IOException | InterruptedException e) {
                log.error("shutdown failed", e);
            }
        }));
        log.info("metrics on http://localhost:{}/metrics", metrics.port());
        server.awaitTermination();
    }
}
