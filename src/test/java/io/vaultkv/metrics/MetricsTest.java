package io.vaultkv.metrics;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.KeyValueGrpc;
import io.vaultkv.proto.PutRequest;
import io.vaultkv.replication.ReplicationService;
import io.vaultkv.server.KeyValueService;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MetricsTest {

    @TempDir
    Path dir;

    @Test
    void scrapeShowsRequestsAndEngineState() throws Exception {
        try (StorageEngine engine = StorageEngine.open(dir, 1024 * 1024, false);
                Metrics metrics = new Metrics(engine, new ReplicationService(engine),
                        new InetSocketAddress("localhost", 0))) {
            Server server = ServerBuilder.forPort(0)
                    .addService(ServerInterceptors.intercept(
                            new KeyValueService(engine), metrics.requestTimer()))
                    .build()
                    .start();
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress("localhost", server.getPort())
                    .usePlaintext()
                    .build();
            try (HttpClient http = HttpClient.newHttpClient()) {
                KeyValueGrpc.newBlockingStub(channel).put(PutRequest.newBuilder()
                        .setKey(ByteString.copyFromUtf8("k"))
                        .build());

                String scrape = http.send(
                        HttpRequest.newBuilder(URI.create(
                                "http://localhost:" + metrics.port() + "/metrics")).build(),
                        HttpResponse.BodyHandlers.ofString()).body();

                assertTrue(scrape.contains(
                        "vaultkv_requests_seconds_count{method=\"Put\",status=\"OK\"} 1"), scrape);
                assertTrue(scrape.contains("vaultkv_keys 1"), scrape);
                assertTrue(scrape.contains("vaultkv_last_lsn 1"), scrape);
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
                server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }
}
