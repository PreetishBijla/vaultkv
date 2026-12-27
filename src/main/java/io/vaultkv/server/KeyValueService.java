package io.vaultkv.server;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.vaultkv.engine.StorageEngine;
import io.vaultkv.proto.DeleteRequest;
import io.vaultkv.proto.DeleteResponse;
import io.vaultkv.proto.GetRequest;
import io.vaultkv.proto.GetResponse;
import io.vaultkv.proto.KeyValueGrpc;
import io.vaultkv.proto.PutRequest;
import io.vaultkv.proto.PutResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Translates gRPC calls into engine calls. No storage logic lives here. */
public final class KeyValueService extends KeyValueGrpc.KeyValueImplBase {

    private static final Logger log = LoggerFactory.getLogger(KeyValueService.class);

    private final StorageEngine engine;

    public KeyValueService(StorageEngine engine) {
        this.engine = engine;
    }

    @Override
    public void put(PutRequest request, StreamObserver<PutResponse> out) {
        handle(out, () -> {
            engine.put(request.getKey().toByteArray(), request.getValue().toByteArray());
            return PutResponse.getDefaultInstance();
        });
    }

    @Override
    public void get(GetRequest request, StreamObserver<GetResponse> out) {
        handle(out, () -> engine.get(request.getKey().toByteArray())
                .map(v -> GetResponse.newBuilder()
                        .setFound(true)
                        .setValue(ByteString.copyFrom(v))
                        .build())
                .orElse(GetResponse.getDefaultInstance()));
    }

    @Override
    public void delete(DeleteRequest request, StreamObserver<DeleteResponse> out) {
        handle(out, () -> DeleteResponse.newBuilder()
                .setDeleted(engine.delete(request.getKey().toByteArray()))
                .build());
    }

    private interface Call<T> {
        T run() throws Exception;
    }

    private static <T> void handle(StreamObserver<T> out, Call<T> call) {
        T response;
        try {
            response = call.run();
        } catch (IllegalArgumentException e) { // the client's fault
            out.onError(Status.INVALID_ARGUMENT.withDescription(e.getMessage())
                    .asRuntimeException());
            return;
        } catch (Exception e) { // ours: log details, don't leak them
            log.error("request failed", e);
            out.onError(Status.INTERNAL.withDescription("storage error").asRuntimeException());
            return;
        }
        out.onNext(response);
        out.onCompleted();
    }
}
