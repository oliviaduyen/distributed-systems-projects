// Participant.java (Updated for shortId logs)
package com.example;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import twopc.DecisionRequest;
import twopc.DecisionResponse;
import twopc.TwoPhaseCommitServiceGrpc;
import twopc.TwoPhaseCommitServiceOuterClass.*;

import twopc.ParticipantGrpc;
import twopc.VoteRequest;
import twopc.VoteResponse;

public class Participant extends TwoPhaseCommitServiceGrpc.TwoPhaseCommitServiceImplBase {
    private final String nodeId;
    private final boolean voteCommit;
    private final String pythonHost;
    private final int pythonPort;

    public Participant(String nodeId, boolean voteCommit, String pythonHost, int pythonPort) {
        this.nodeId = nodeId;
        this.voteCommit = voteCommit;
        this.pythonHost = pythonHost;
        this.pythonPort = pythonPort;
    }

    @Override
    public void vote(twopc.VoteRequest request, StreamObserver<twopc.VoteResponse> responseObserver) {
        String shortId = nodeId.replace("javaparticipant", "participant");
        System.out.printf("Phase VOTE of %s receives RPC Vote from Phase VOTE of Node Coordinator%n", shortId);

        boolean pythonVote = callPythonVotingPhase(request.getTransactionId());

        twopc.VoteResponse response = twopc.VoteResponse.newBuilder()
                .setNodeId(nodeId)
                .setVoteCommit(pythonVote)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    private boolean callPythonVotingPhase(String transactionId) {
        String shortId = nodeId.replace("javaparticipant", "participant");
        String target = pythonHost + ":" + pythonPort;
        System.out.printf("Phase VOTE of %s sends RPC OnVoteRequest to Phase VOTE of Node Python participant at %s%n",
                shortId, target);

        ManagedChannel channel = null;
        try {
            channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
            ParticipantGrpc.ParticipantBlockingStub stub = ParticipantGrpc.newBlockingStub(channel);

            VoteRequest voteRequest = VoteRequest.newBuilder()
                    .setTransactionId(transactionId)
                    .build();

            VoteResponse voteResponse = stub.onVoteRequest(voteRequest);

            System.out.printf("Phase VOTE of %s received decision '%s' from Phase VOTE of Node %s%n",
                    shortId, voteResponse.getDecision(), voteResponse.getParticipantId());

            return voteResponse.getDecision().equalsIgnoreCase("VOTE_COMMIT");
        } catch (Exception e) {
            System.err.printf("Phase VOTE of %s failed to contact Python participant at %s: %s%n",
                    shortId, target, e.getMessage());
            return false; // default to VOTE_ABORT
        } finally {
            if (channel != null) {
                channel.shutdown();
            }
        }
    }

    @Override
    public void decision(DecisionRequest request, StreamObserver<DecisionResponse> responseObserver) {
        String shortId = nodeId.replace("javaparticipant", "participant");
        System.out.printf("Phase DECISION of %s receives RPC Decision from Phase DECISION of Node Coordinator%n",
                shortId);

        boolean decision = request.getGlobalCommit();
        String result = decision ? "COMMITTED" : "ABORTED";
        System.out.printf("Node %s: Transaction %s is %s%n", shortId, request.getTransactionId(), result);

        DecisionResponse response = DecisionResponse.newBuilder()
                .setNodeId(nodeId)
                .setStatus(result)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    public static void startServer(String nodeId, int port, boolean voteCommit, String pythonHost, int pythonPort)
            throws Exception {

        Server server = ServerBuilder.forPort(port)
                .addService(new Participant(nodeId, voteCommit, pythonHost, pythonPort))
                .build();

        System.out.printf("Participant %s running on port %d%n", nodeId.replace("javaparticipant", "participant"),
                port);
        server.start();
        server.awaitTermination();
    }
}
