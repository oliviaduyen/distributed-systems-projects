# Imports for gRPC, threading, time control, randomness, and system args
import grpc
import raft_pb2
import raft_pb2_grpc
import threading
import time
import random
import sys
from concurrent import futures

# Class implementing the behavior of a Raft node
class RaftNode(raft_pb2_grpc.RaftServiceServicer):
    def __init__(self, node_id, peers):
        self.node_id = node_id               # Unique ID of this node
        self.peers = peers                   # List of other nodes (addresses)
        self.state = 'Follower'              # Node starts as follower
        self.current_term = 0                # Logical clock
        self.voted_for = None                # ID of candidate voted for in current term
        self.lock = threading.Lock()         # Lock to protect shared state
        self.votes_received = 0              # Count of votes received during election
        self.leader_id = None                # Who is the current known leader

        self.reset_election_timeout()        # Randomize initial election timeout
        self.heartbeat_interval = 1          # Heartbeat timeout fixed to 1 second

    # Reset election timer to a random duration in [1.5, 3] seconds
    def reset_election_timeout(self):
        self.election_timeout = random.uniform(1.5, 3.0)
        self.last_heartbeat = time.time()  # Track last heartbeat timestamp

    # Start election timer thread; if this node becomes a leader, start sending heartbeats
    def start(self):
        threading.Thread(target=self.election_timer).start()
        if self.state == "Leader":
            threading.Thread(target=self.send_heartbeats).start()

    # Monitor for election timeout; start new election if no heartbeat is received in time
    def election_timer(self):
        while True:
            time.sleep(0.1)
            if self.state != 'Leader' and time.time() - self.last_heartbeat > self.election_timeout:
                self.start_election()

    # Trigger election: transition to Candidate, increment term, vote for self, request votes
    def start_election(self):
        with self.lock:
            self.state = 'Candidate'
            self.current_term += 1
            self.voted_for = self.node_id
            self.votes_received = 1  # Count self vote
            print(f"[Node {self.node_id}] Starting election for term {self.current_term}")

        # Send RequestVote RPCs to all peers
        for peer in self.peers:
            threading.Thread(target=self.send_request_vote, args=(peer,)).start()

    # Send a RequestVote RPC to one peer
    def send_request_vote(self, peer):
        try:
            with grpc.insecure_channel(peer) as channel:
                stub = raft_pb2_grpc.RaftServiceStub(channel)
                node_number = peer.split(':')[0].replace("node", "")
                print(f"[Node {self.node_id}] sends RPC RequestVote to Node {node_number}")
                response = stub.RequestVote(
                    raft_pb2.VoteRequest(term=self.current_term, candidateId=self.node_id)
                )
                self.handle_vote_response(response) # Handle peer's response
        except Exception as e:
            print(f"[Node {self.node_id}] RequestVote to Node {peer} failed: {e}")

    # Process response to a vote request; if majority votes received, become leader
    # Process to be the leader
    def handle_vote_response(self, response):
        with self.lock:
            if response.term > self.current_term:
                # Step down if peer has higher term
                self.current_term = response.term
                self.state = 'Follower'
                self.voted_for = None
                return
            if response.voteGranted:
                self.votes_received += 1
                # Become leader if majority votes acquired
                if self.votes_received > len(self.peers) // 2 and self.state == 'Candidate':
                    print(f"[Node {self.node_id}] becomes Leader for term {self.current_term}")
                    self.state = 'Leader'
                    self.leader_id = self.node_id
                    self.start()  # Start sending heartbeats

    # Leader sends heartbeat to all followers periodically
    def send_heartbeats(self):
        while self.state == 'Leader':
            for peer in self.peers:
                threading.Thread(target=self.send_append_entries, args=(peer,)).start()
            time.sleep(self.heartbeat_interval)
    # Every second (heartbeat_interval = 1)
    # A separate thread is launched for each peer to send them a heartbeat.


    # Send AppendEntries RPC (heartbeat) to one peer
    def send_append_entries(self, peer):
        try:
            with grpc.insecure_channel(peer) as channel:
                stub = raft_pb2_grpc.RaftServiceStub(channel)
                print(f"[Node {self.node_id}] sends RPC AppendEntries to Node {peer.split(':')[0]}")
                stub.AppendEntries(
                    raft_pb2.AppendEntriesRequest(term=self.current_term, leaderId=self.node_id)
                )
        except Exception as e:
            print(f"[Node {self.node_id}] AppendEntries to Node {peer} failed: {e}")

    # ---------- gRPC Service Methods ----------

    # gRPC server handler for RequestVote from a candidate
    def RequestVote(self, request, context):
        print(f"[Node {self.node_id}] runs RPC RequestVote called by Node {request.candidateId}")
        with self.lock:
            # Reject if candidate's term is outdated/stale
            if request.term < self.current_term:
                return raft_pb2.VoteResponse(term=self.current_term, voteGranted=False)

            # Vote if not voted yet or voted for same candidate
            if self.voted_for is None or self.voted_for == request.candidateId:
                self.voted_for = request.candidateId
                self.current_term = request.term
                self.reset_election_timeout()
                return raft_pb2.VoteResponse(term=self.current_term, voteGranted=True)

            return raft_pb2.VoteResponse(term=self.current_term, voteGranted=False)

    # gRPC server handler for AppendEntries (heartbeat)
    def AppendEntries(self, request, context):
        print(f"[Node {self.node_id}] runs RPC AppendEntries called by Node {request.leaderId}")
        with self.lock:
            if request.term >= self.current_term:
                # Update to follower if valid leader
                self.state = 'Follower'
                self.leader_id = request.leaderId
                self.current_term = request.term
                self.reset_election_timeout()
                return raft_pb2.AppendEntriesResponse(term=self.current_term, success=True)
            else:
                return raft_pb2.AppendEntriesResponse(term=self.current_term, success=False)
                 # Reject if leader term is older

    def GetLeader(self, request, context):
        # Called by Java to ask which node is the leader
        caller_peer = context.peer()

        # Extract caller's IP (for logging)
        parts = caller_peer.split(':')
        caller_ip = parts[1] if len(parts) > 1 else caller_peer


        print(f"[Node {self.node_id}] runs RPC GetLeader called by Java node at {caller_ip}")
        
        # Reply with leader ID if known, else -1
        return raft_pb2.LeaderResponse(leaderId=self.leader_id if self.leader_id else -1)


# ---------- Server Startup Code ----------

# gRPC server entry point
def serve(port, node_id, peers):
     # Initialize gRPC server with thread pool
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))

    # Create a RaftNode instance and register it with the server(gRPC)
    node = RaftNode(node_id, peers)
    raft_pb2_grpc.add_RaftServiceServicer_to_server(node, server)

    # Bind server to port and start it
    server.add_insecure_port(f'[::]:{port}')
    server.start()

    # Start election timer (and heartbeat if leader)
    node.start()
    print(f"[Node {node_id}] Started on port {port}")

    # Keep server running
    server.wait_for_termination()

# Main entry point (args: port, node_id, peer1, peer2, ...)
if __name__ == '__main__':
    port = sys.argv[1]
    node_id = int(sys.argv[2])
    peers = sys.argv[3:]
    serve(port, node_id, peers)
