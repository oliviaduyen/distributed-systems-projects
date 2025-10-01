package com.example;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

public class Main {
    public static void main(String[] args) throws IOException, InterruptedException {
        if (args.length < 2) {
            System.err.println("Usage: java Main <node_id> <peer1> <peer2> ...");
            System.exit(1);
        }

        int nodeId = Integer.parseInt(args[0]);
        List<String> peers = Arrays.asList(Arrays.copyOfRange(args, 1, args.length));
        int port = 60050 + nodeId;

        RaftServiceImpl service = new RaftServiceImpl(nodeId, peers);
        Server server = ServerBuilder.forPort(port)
                .addService(service)
                .build();

        System.out.printf("[Node %d] gRPC server starting on port %d...\n", nodeId, port);
        server.start();
        server.awaitTermination();
    }
}
