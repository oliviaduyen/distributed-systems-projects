package com.example;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import raft.Raft;
import raft.RaftServiceGrpc;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class RaftServiceImpl extends RaftServiceGrpc.RaftServiceImplBase {
    private final int nodeId;
    private final List<String> peers;
    private int currentTerm = 0;
    private int commitIndex = 0;
    private int lastApplied = 0;
    private int votedFor = -1;
    private int leaderId = -1;
    private final List<Raft.Entry> log = new CopyOnWriteArrayList<>();

    // For potential future use in fine-grained log tracking.
    private final Map<Integer, Integer> matchIndex = new ConcurrentHashMap<>();
    private final Map<Integer, Integer> nextIndex = new ConcurrentHashMap<>();

    public RaftServiceImpl(int nodeId, List<String> peers) {
        this.nodeId = nodeId;
        this.peers = peers;
    }

    // ------------------ RPC Implementations ------------------

    // This method is called on the server side when a RequestVote RPC is received.
    public void requestVote(Raft.VoteRequest request, StreamObserver<Raft.VoteResponse> responseObserver) {
        System.out.printf("Node %d runs RPC RequestVote called by Node %d\n", nodeId, request.getCandidateId());
        boolean voteGranted = false;
        if (request.getTerm() >= currentTerm && (votedFor == -1 || votedFor == request.getCandidateId())) {
            currentTerm = request.getTerm();
            votedFor = request.getCandidateId();
            voteGranted = true;
        }
        responseObserver.onNext(Raft.VoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(voteGranted).build());
        responseObserver.onCompleted();
    }

    // This method is called on the server side when an AppendEntries RPC is received.
    public void appendEntries(Raft.AppendEntriesRequest request, StreamObserver<Raft.AppendEntriesResponse> responseObserver) {
        System.out.printf("Node %d runs RPC AppendEntries called by Node %d\n", nodeId, request.getLeaderId());

        // Print current log on follower BEFORE receiving new log from leader.
        System.out.printf("[Node %d] Local log BEFORE receiving new entries: %s\n", nodeId, getLogString());

        boolean success = false;
        if (request.getTerm() >= currentTerm) {
            currentTerm = request.getTerm();
            leaderId = request.getLeaderId();

            // Simulate log replication by clearing and replacing the log.
            log.clear();
            log.addAll(request.getEntriesList());

            // Print the new log on follower AFTER receiving new log.
            System.out.printf("[Node %d] Local log AFTER receiving new entries: %s\n", nodeId, getLogString());

            if (request.getLeaderCommit() > commitIndex) {
                commitIndex = Math.min(request.getLeaderCommit(), log.size());
            }
            applyLogs();
            success = true;
        }
        responseObserver.onNext(Raft.AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(success).build());
        responseObserver.onCompleted();
    }

    // This method is called when a client sends a clientOperation request.
    public void clientOperation(Raft.ClientRequest request, StreamObserver<Raft.ClientResponse> responseObserver) {
        // If leader is not known, try obtaining it from a Python node (or alternate source)
        if (leaderId == -1) {
            String host ="node"+String.valueOf(nodeId);
            int pythonport=5000+nodeId;
            leaderId = getLeaderFromPython(host, pythonport);  // adjust host/port as needed
        }
        System.out.println("Leader id from Python: " + leaderId);

        // If this node is not the leader, forward the request to the leader.
        if (nodeId != leaderId) {
            // Find the leader's address from the peers list.
            String leaderAddress = null;
            for (String peer : peers) {
                // Assuming peer strings are in the format "javanodeX:port".
                if (peer.contains("javanode" + leaderId + ":")) {
                    leaderAddress = peer;
                    break;
                }
            }
            if (leaderAddress == null) {
                System.out.println("Leader address for leaderId " + leaderId + " not found in peers.");
                responseObserver.onNext(Raft.ClientResponse.newBuilder()
                        .setResult("Leader address not found.")
                        .setSuccess(false)
                        .setLeaderId(leaderId)
                        .build());
                responseObserver.onCompleted();
                return;
            }
            // Extract leader node id from leaderAddress
            String leaderNodeId = leaderAddress.replaceAll(".*javanode", "").split(":")[0];
            // Client-side log for forwarding the RPC.
            System.out.printf("Node %d sends RPC clientOperation to Node %s\n", nodeId, leaderNodeId);
            try {
                ManagedChannel channel = ManagedChannelBuilder.forTarget(leaderAddress)
                        .usePlaintext()
                        .build();
                RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);
                Raft.ClientResponse leaderResponse = stub.clientOperation(request);
                channel.shutdown();
                responseObserver.onNext(leaderResponse);
                responseObserver.onCompleted();
                return;
            } catch (Exception e) {
                System.out.println("Exception while forwarding client request to leader: " + e.getMessage());
                responseObserver.onNext(Raft.ClientResponse.newBuilder()
                        .setResult("Forwarding failed: " + e.getMessage())
                        .setSuccess(false)
                        .setLeaderId(leaderId)
                        .build());
                responseObserver.onCompleted();
                return;
            }
        }

        // If this node is the leader, process the client request.
        int newIndex = log.size() + 1;
        Raft.Entry newEntry = Raft.Entry.newBuilder()
                .setOperation(request.getOperation())
                .setTerm(currentTerm)
                .setIndex(newIndex)
                .build();
        log.add(newEntry);

        System.out.printf("Node %d (Leader) appends log entry: %s at index %d\n", nodeId, request.getOperation(), newIndex);

        // Create a snapshot of the current log.
        List<Raft.Entry> logSnapshot = new ArrayList<>(log);

        // Leader-side client print: sending AppendEntries RPC to followers.
        System.out.printf("Node %d sends RPC AppendEntries to all followers\n", nodeId);

        // Print the log snapshot being broadcasted.
        System.out.printf("Leader Node %d broadcasting log: %s with commit index set to %d\n", nodeId, getLogStringFromSnapshot(logSnapshot), newIndex);

        // Broadcast AppendEntries RPC to all followers and wait for ACKs.
        boolean majorityAck = broadcastAppendEntries(newIndex, logSnapshot);

        if (majorityAck) {
            commitIndex = newIndex;
            applyLogs();
            responseObserver.onNext(Raft.ClientResponse.newBuilder()
                    .setResult("Operation committed: " + request.getOperation())
                    .setSuccess(true)
                    .setLeaderId(leaderId)
                    .build());
        } else {
            // If majority ACKs are not received, remove the tentative log entry.
            log.remove(log.size() - 1);
            responseObserver.onNext(Raft.ClientResponse.newBuilder()
                    .setResult("Operation failed: insufficient ACKs")
                    .setSuccess(false)
                    .setLeaderId(leaderId)
                    .build());
        }
        responseObserver.onCompleted();
    }

    /**
     * Broadcasts an AppendEntries RPC to each peer with the full log snapshot and the new commit index.
     * Waits for responses and returns true if a majority (including self) acknowledged the update.
     */
    private boolean broadcastAppendEntries(int newCommitIndex, List<Raft.Entry> logSnapshot) {
        // Calculate required ACKs: majority of all nodes (including self)
        int totalNodes = peers.size() + 1; // self plus peers
        int requiredAcks = (totalNodes / 2) + 1;
        AtomicInteger ackCounter = new AtomicInteger(1); // self always ACKs
        CountDownLatch latch = new CountDownLatch(peers.size());

        for (String peer : peers) {
            new Thread(() -> {
                try {
                    // Extract destination node id from peer string in format "javanodeX:port"
                    String destNodeId = peer.replaceAll(".*javanode", "").split(":")[0];
                    // Client-side printing of AppendEntries RPC call.
                   // System.out.printf("Node %d sends RPC AppendEntries to Node %s\n", nodeId, destNodeId);

                    ManagedChannel channel = ManagedChannelBuilder.forTarget(peer)
                            .usePlaintext()
                            .build();
                    RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);

                    // Build the AppendEntriesRequest with the full log snapshot and commit index.
                    Raft.AppendEntriesRequest request = Raft.AppendEntriesRequest.newBuilder()
                            .setTerm(currentTerm)
                            .setLeaderId(nodeId)
                            .addAllEntries(logSnapshot)
                            .setLeaderCommit(newCommitIndex)
                            .build();
                    System.out.printf("Leader Node %d sending AppendEntries to %s with log: %s\n",
                            nodeId, destNodeId, getLogStringFromSnapshot(logSnapshot));
                    Raft.AppendEntriesResponse response = stub.appendEntries(request);
                    if (response.getSuccess()) {
                        ackCounter.incrementAndGet();
                    }
                    channel.shutdown();
                } catch (Exception e) {
                    System.out.println("Leader Node " + nodeId + ": Failed to send AppendEntries to " + peer + ": " + e.getMessage());
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        try {
            // Wait up to 5 seconds for all responses.
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            System.out.println("Broadcast AppendEntries interrupted: " + e.getMessage());
        }

        System.out.printf("Leader Node %d: Received %d ACKs (required: %d)\n", nodeId, ackCounter.get(), requiredAcks);
        return ackCounter.get() >= requiredAcks;
    }

    private void applyLogs() {
        while (lastApplied < commitIndex && lastApplied < log.size()) {
            Raft.Entry entry = log.get(lastApplied);
            System.out.printf("[Node %d] Applying operation at index %d: %s\n", nodeId, entry.getIndex(), entry.getOperation());
            lastApplied++;
        }
    }

    private int getLeaderFromPython(String pythonHost, int pythonPort) {
        String target = pythonHost + ":" + pythonPort;
        try {
            ManagedChannel channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
            RaftServiceGrpc.RaftServiceBlockingStub stub = RaftServiceGrpc.newBlockingStub(channel);
            Raft.LeaderResponse response = stub.getLeader(Raft.LeaderRequest.newBuilder().build());
            channel.shutdown();
            return response.getLeaderId();
        } catch (Exception e) {
            System.out.println("Failed to query Python node for leader: " + e.getMessage());
            return -1;
        }
    }

    // Helper method to get a string representation of the local log.
    private String getLogString() {
        StringBuilder sb = new StringBuilder();
        for (Raft.Entry entry : log) {
            sb.append(String.format("[index=%d, op=%s] ", entry.getIndex(), entry.getOperation()));
        }
        return sb.toString();
    }

    // Helper method to create a string representation from a log snapshot.
    private String getLogStringFromSnapshot(List<Raft.Entry> snapshot) {
        StringBuilder sb = new StringBuilder();
        for (Raft.Entry entry : snapshot) {
            sb.append(String.format("[index=%d, op=%s] ", entry.getIndex(), entry.getOperation()));
        }
        return sb.toString();
    }
}
