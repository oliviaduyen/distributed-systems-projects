
package com.example;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import twopc.DecisionRequest;
import twopc.TwoPhaseCommitServiceGrpc;
import twopc.TwoPhaseCommitServiceGrpc.TwoPhaseCommitServiceBlockingStub;
import twopc.TwoPhaseCommitServiceOuterClass.*;
import twopc.VoteRequest;
import twopc.VoteResponse;

import java.util.*;

public class Coordinator {
    private final List<String> participantAddresses;

    public Coordinator(List<String> addresses) {
        this.participantAddresses = addresses;
    }

    public void start(String transactionId) {
        Map<String, Boolean> votes = new HashMap<>();

        for (String address : participantAddresses) {


            ManagedChannel channel = ManagedChannelBuilder.forTarget(address).usePlaintext().build();
            TwoPhaseCommitServiceBlockingStub
                    stub = TwoPhaseCommitServiceGrpc.newBlockingStub(channel);

            System.out.printf("Phase VOTE of Node Coordinator sends RPC Vote to Phase VOTE of Node %s\n", address);

            try {
                Thread.sleep(10000);  // ⏳ 10 second delay
            } catch (InterruptedException e) {
                System.err.println("Sleep interrupted: " + e.getMessage());
            }
            VoteRequest voteReq = VoteRequest.newBuilder().setTransactionId(transactionId).build();
            VoteResponse voteRes = stub.vote(voteReq);
            votes.put(voteRes.getNodeId(), voteRes.getVoteCommit());
            channel.shutdown();
        }

        boolean globalCommit = !votes.containsValue(false);
        System.out.printf("Coordinator decision for transaction %s: %s\n", transactionId, globalCommit ? "COMMIT" : "ABORT");

        for (String address : participantAddresses) {
            ManagedChannel channel = ManagedChannelBuilder.forTarget(address).usePlaintext().build();
            TwoPhaseCommitServiceBlockingStub stub = TwoPhaseCommitServiceGrpc.newBlockingStub(channel);

            System.out.printf("Phase DECISION of Node Coordinator sends RPC Decision to Phase DECISION of Node %s\n", address);
            DecisionRequest decReq = DecisionRequest.newBuilder()
                    .setTransactionId(transactionId)
                    .setGlobalCommit(globalCommit)
                    .build();
            stub.decision(decReq);
            channel.shutdown();
        }
    }
}
