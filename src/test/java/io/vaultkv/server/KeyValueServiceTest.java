package io.vaultkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import io.vaultkv.proto.DeleteRequest;
import io.vaultkv.proto.GetRequest;
import io.vaultkv.proto.KeyValueGrpc;
import io.vaultkv.proto.PutRequest;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KeyValueServiceTest {

    @TempDir
    Path dir;

    private StorageEngine engine;
    private Server server;
    private ManagedChannel channel;
    private KeyValueGrpc.KeyValueBlockingStub stub;

    @BeforeEach
    void start() throws IOException {
        engine = StorageEngine.open(dir, 1024 * 1024, false);
        server = ServerBuilder.forPort(0) // any free port
                .addService(new KeyValueService(engine))
                .build()
                .start();
        channel = ManagedChannelBuilder.forAddress("localhost", server.getPort())
                .usePlaintext()
                .build();
        stub = KeyValueGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stop() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        engine.close();
    }

    @Test
    void putGetDeleteOverTheNetwork() {
        ByteString key = ByteString.copyFromUtf8("k");
        GetRequest get = GetRequest.newBuilder().setKey(key).build();
        assertFalse(stub.get(get).getFound());

        stub.put(PutRequest.newBuilder()
                .setKey(key)
                .setValue(ByteString.copyFromUtf8("v"))
                .build());
        assertEquals("v", stub.get(get).getValue().toStringUtf8());

        assertTrue(stub.delete(DeleteRequest.newBuilder().setKey(key).build()).getDeleted());
        assertFalse(stub.get(get).getFound());
    }

    @Test
    void emptyKeyIsTheClientsError() {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class,
                () -> stub.put(PutRequest.getDefaultInstance()));
        assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
    }
}
