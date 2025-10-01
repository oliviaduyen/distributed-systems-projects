# Import the gRPC library for communication
import grpc
# Used to handle multiple incoming connections
from concurrent import futures
# Needed to read command-line arguments
import sys
# Used for simulating a random vote (though hardcoded here)
import random
# Import the generated gRPC message classes from the .proto file
import two_phase_commit_pb2
# Import the generated gRPC service classes
import two_phase_commit_pb2_grpc

# Define the gRPC service class for Participant, which implements the generated gRPC service interface
class ParticipantServicer(two_phase_commit_pb2_grpc.ParticipantServicer):
    # Constructor: store the participant ID
    def __init__(self, participant_id):
        self.participant_id = participant_id

    # This method is called when the coordinator sends a vote request
    def OnVoteRequest(self, request, context):
        # Log that the participant has received the vote request
        print(f"Phase VOTE of Node {self.participant_id} receives RPC OnVoteRequest from Phase VOTE of Node Java participant", flush=True)

        # Simulate the vote decision (hardcoded to always commit)
        vote_commit = 8 > 0.2
        # Set the decision string accordingly
        decision = "VOTE_COMMIT" if vote_commit else "VOTE_ABORT"
        # Log the decision
        print(f"[{self.participant_id}] Decision: {decision}")

        # Return a VoteResponse message back to the requester
        return two_phase_commit_pb2.VoteResponse(
            participant_id=self.participant_id,  # ID of this participant
            node_id=self.participant_id,         # Node ID (same here)
            decision=decision,                   # Decision string
            vote_commit=vote_commit              # Boolean flag for the decision
        )

# Function to start the gRPC server for the participant
def serve(participant_id, port):
    # Create a new gRPC server with thread pool
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    # Register the Participant service to the server
    two_phase_commit_pb2_grpc.add_ParticipantServicer_to_server(
        ParticipantServicer(participant_id), server
    )
    # Add port to listen on
    server.add_insecure_port(f'[::]:{port}')
    # Start the server
    server.start()
    # Print server started log
    print(f"[{participant_id}] Participant voting-phase server running on port {port}", flush=True)
    # Keep the server running
    server.wait_for_termination()

# This block is executed only if this file is run as a script (not imported)
if __name__ == "__main__":
    # Check command-line arguments: expect 3 (script name + 2 others)
    if len(sys.argv) != 4:
        print("Usage: python participant.py <participant_id> <port>", flush=True)
        sys.exit(1)

    # First argument is participant ID
    participant_id = sys.argv[1]

    # Second argument is the port number; must be convertible to int
    try:
        port = int(sys.argv[2])
    except ValueError:
        print("Port must be an integer.")
        sys.exit(1)

    # Start the participant server
    serve(participant_id, port)
