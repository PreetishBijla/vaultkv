package io.vaultkv.server;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.vaultkv.compaction.BackgroundCompactor;
import io.vaultkv.engine.StorageEngine;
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

/** Usage: VaultServer [port] [dataDir] */
public final class VaultServer {

    private static final Logger log = LoggerFactory.getLogger(VaultServer.class);

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9090;
        Path dataDir = Path.of(args.length > 1 ? args[1] : "data");

        StorageEngine engine = StorageEngine.open(dataDir, 64 * 1024 * 1024, true);
        BackgroundCompactor compactor = new BackgroundCompactor(engine, Duration.ofMinutes(1));
        ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();

        // Loopback only: there is no authentication or TLS
        Server server = NettyServerBuilder
                .forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), port))
                .executor(requests)
                .addService(new KeyValueService(engine))
                .build()
                .start();
        log.info("VaultKV listening on port {}, data in {}", port, dataDir.toAbsolutePath());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                compactor.close();
                requests.close();
                engine.close();
            } catch (IOException | InterruptedException e) {
                log.error("shutdown failed", e);
            }
        }));
        server.awaitTermination();
    }
}
