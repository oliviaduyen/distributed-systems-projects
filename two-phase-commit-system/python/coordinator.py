# Import gRPC communication library
import grpc
# Import the generated gRPC message definitions
import two_phase_commit_pb2
# Import the generated gRPC stub interface
import two_phase_commit_pb2_grpc

# List of all participant server addresses (hostname:port)
PARTICIPANTS = [
    'participant1:50051',
    'participant2:50052',
    'participant3:50053',
    'participant4:50054',
    'participant5:50055'
]

# Coordinator class that sends vote requests and collects decisions
class Coordinator:
    # Constructor initializes gRPC stubs for all participants
    def __init__(self):
        self.participant_stubs = []
        # For each participant address
        for address in PARTICIPANTS:
            # Create gRPC channel
            channel = grpc.insecure_channel(address)
            # Create stub for the participant service
            stub = two_phase_commit_pb2_grpc.ParticipantStub(channel)
            # Store address and stub as a tuple
            self.participant_stubs.append((address, stub))

    # Function to initiate voting with all participants
    def request_votes(self, transaction_id, transaction_data):
        # Log beginning of vote phase
        print(f"[Coordinator] Sending vote requests for transaction {transaction_id}...")
        responses = []

        # Send a vote request to each participant using gRPC
        for address, stub in self.participant_stubs:
            try:
                # Log the outgoing request
                print(f"Phase VOTE of Node Coordinator sends RPC OnVoteRequest to Phase VOTE of Node {address}")
                # Construct the vote request
                request = two_phase_commit_pb2.VoteRequest(
                    transaction_id=transaction_id,
                    transaction_data=transaction_data
                )
                # Call the remote OnVoteRequest RPC and receive response
                response = stub.OnVoteRequest(request)
                # Log that coordinator received a response
                # Logs and collects the responses (either VOTE_COMMIT or VOTE_ABORT))
                print(f"Phase VOTE of Node {address} sends RPC OnVoteRequest to Phase VOTE of Node Coordinator")
                print(f"[Coordinator] Received {response.decision} from {response.participant_id}")
                # Save the response
                responses.append(response)

            except Exception as e:
                # If something goes wrong, log the error and count as VOTE_ABORT
                print(f"[Coordinator] Error contacting {address}: {e}")
                responses.append(two_phase_commit_pb2.VoteResponse(
                    participant_id=address,
                    decision="VOTE_ABORT",
                    vote_commit=False,
                    node_id="coordinator"
                ))

        # Return the list of responses
        return responses

# This runs if the script is executed directly
if __name__ == "__main__":
    # Create a Coordinator object
    coordinator = Coordinator()

    # Set a mock transaction ID and SQL-like string
    transaction_id = "tx123"
    transaction_data = "UPDATE account SET balance=balance-100 WHERE id=1"

    # Send vote requests to all participants and get their decisions
    responses = coordinator.request_votes(transaction_id, transaction_data)

    # If ALL participants voted to commit
    # Logs that it will commit. Otherwise, it aborts.
    if all(res.vote_commit for res in responses):
        print("[Coordinator] All participants voted COMMIT. Proceed to COMMIT phase.")
    else:
        print("[Coordinator] At least one participant voted ABORT. Abort the transaction.")
