package io.vaultkv.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import io.vaultkv.proto.DeleteRequest;
import io.vaultkv.proto.GetRequest;
import io.vaultkv.proto.GetResponse;
import io.vaultkv.proto.KeyValueGrpc;
import io.vaultkv.proto.PutRequest;
import java.util.concurrent.TimeUnit;

/** Usage: [--port N] put KEY VALUE | get KEY | delete KEY */
public final class VaultCli {

    public static void main(String[] args) throws InterruptedException {
        if (args.length > 1 && args[0].equals("--port")) {
            System.setProperty("port", args[1]);
            args = java.util.Arrays.copyOfRange(args, 2, args.length);
        }
        boolean valid = args.length == 2 && (args[0].equals("get") || args[0].equals("delete"))
                || args.length == 3 && args[0].equals("put");
        if (!valid) {
            System.out.println("usage: [--port N] put KEY VALUE | get KEY | delete KEY");
            return;
        }
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", Integer.getInteger("port", 9090))
                .usePlaintext()
                .build();
        try {
            var stub = KeyValueGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS);
            ByteString key = ByteString.copyFromUtf8(args[1]);
            switch (args[0]) {
                case "put" -> {
                    stub.put(PutRequest.newBuilder()
                            .setKey(key)
                            .setValue(ByteString.copyFromUtf8(args[2]))
                            .build());
                    System.out.println("OK");
                }
                case "get" -> {
                    GetResponse r = stub.get(GetRequest.newBuilder().setKey(key).build());
                    System.out.println(r.getFound() ? r.getValue().toStringUtf8() : "(not found)");
                }
                default -> System.out.println(
                        stub.delete(DeleteRequest.newBuilder().setKey(key).build()).getDeleted()
                                ? "deleted" : "(not found)");
            }
        } catch (StatusRuntimeException e) {
            System.out.println("error: " + e.getStatus().getDescription());
        } finally {
            channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
