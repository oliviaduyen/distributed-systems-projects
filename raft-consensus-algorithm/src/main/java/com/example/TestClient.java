package com.example;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import raft.Raft;
import raft.RaftServiceGrpc;

public class TestClient {
    public static void main(String[] args) {
        // The target server can be passed as a command-line argument; default to "javanode1:60051" if not provided.
        String target = args.length > 0 ? args[0] : "javanode2:60052";

        // Create a channel to the target node.
        ManagedChannel channel = ManagedChannelBuilder.forTarget(target)
                .usePlaintext() // For testing, use plaintext (no TLS)
                .build();

        // Create a blocking stub.
        RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

        // Build a sample client request
        Raft.ClientRequest request = Raft.ClientRequest.newBuilder()
                .setOperation("Test Operation")
                .build();


        Raft.ClientResponse response = stub.clientOperation(request);

        // Print the response received from the server.
        System.out.println("Client Received: " + response.getResult() +
                ", success=" + response.getSuccess() +
                ", leaderId=" + response.getLeaderId());

        // Shutdown the channel
        channel.shutdown();
    }
}
