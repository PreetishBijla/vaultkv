package io.vaultkv.metrics;

import com.sun.net.httpserver.HttpServer;
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.replication.ReplicationService;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/** Collects this node's metrics and serves them for Prometheus to scrape. */
public final class Metrics implements AutoCloseable {

    private final PrometheusMeterRegistry registry =
            new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final HttpServer http;

    public Metrics(StorageEngine engine, ReplicationService replication, int port)
            throws IOException {
        Gauge.builder("vaultkv.keys", engine, StorageEngine::keyCount)
                .description("Live keys")
                .register(registry);
        // Follower lag = the leader's value minus the follower's
        Gauge.builder("vaultkv.last.lsn", engine, StorageEngine::lastLsn)
                .description("LSN of the newest record on this node")
                .register(registry);
        Gauge.builder("vaultkv.followers", replication, ReplicationService::followerCount)
                .description("Followers streaming from this node")
                .register(registry);

        // Loopback only, like the gRPC port
        http = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        http.createContext("/metrics", exchange -> {
            byte[] body = registry.scrape().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders()
                    .set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        http.start();
    }

    public int port() {
        return http.getAddress().getPort();
    }

    /** Times every request, labelled by method and result. */
    public ServerInterceptor requestTimer() {
        return new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(
                    ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
                Timer.Sample started = Timer.start(registry);
                String method = call.getMethodDescriptor().getBareMethodName();
                return next.startCall(new SimpleForwardingServerCall<Q, R>(call) {
                    @Override
                    public void close(Status status, Metadata trailers) {
                        started.stop(Timer.builder("vaultkv.requests")
                                .tag("method", method)
                                .tag("status", status.getCode().name())
                                .publishPercentileHistogram()
                                .register(registry));
                        super.close(status, trailers);
                    }
                }, headers);
            }
        };
    }

    @Override
    public void close() {
        http.stop(0);
    }
}
