# Raft Consensus Algorithm Implementation

A simplified implementation of the Raft consensus algorithm featuring leader election and log replication mechanisms. This project demonstrates distributed consensus in fault-tolerant systems using both Python and Java components.

## Overview

This implementation covers key aspects of the Raft consensus algorithm:
1. **Leader Election**: Nodes elect a leader through a voting process
2. **Log Replication**: Leader replicates log entries to follower nodes
3. **Client Operations**: Handling client requests through the leader

## Architecture

- **Raft Nodes**: Participate in leader election and log replication
- **Client Interface**: Sends operations to the Raft cluster
- **gRPC Communication**: Protocol Buffers for efficient inter-service communication

## Prerequisites

- Docker and Docker Compose
- Ensure ports 5001-5005 and 60051-60055 are available

## Build and Deployment

### Step 1: Build Docker Images
Navigate to the project directory and build the containers:
```bash
docker-compose build --no-cache
```

### Step 2: Start Python Leader Election Nodes
Start the Python servers for leader election (simplified Raft):
```bash
docker-compose up -d node1 node2 node3 node4 node5
```

### Step 3: Start Java Log Replication Nodes
Start the Java servers for log replication (simplified Raft):
```bash
docker-compose up -d javanode1 javanode2 javanode3 javanode4 javanode5
```

### Step 4: Start Client
Start the client server:
```bash
docker-compose up -d client
```

### Step 5: Monitor Logs
View real-time logs from all containers:
```bash
docker-compose logs -f
```

## Project Structure

```
raft-consensus-algorithm/
├── src/main/java/          # Java implementation
├── python/                 # Python implementation
├── src/main/proto/         # Protocol Buffer definitions
├── docker-compose.yml      # Container orchestration
├── Dockerfile             # Container configuration
└── README.md              # This file
```

## Raft Algorithm Features

### Leader Election
- Nodes start as followers
- Election timeout triggers candidate state
- Candidates request votes from other nodes
- Node with majority votes becomes leader

### Log Replication
- Leader receives client requests
- Leader replicates entries to followers
- Entries are committed when majority acknowledges

### Fault Tolerance
- System continues operating with majority of nodes
- Automatic leader re-election on failures
- Log consistency maintained across nodes

## Protocol Buffer Schema

The system uses gRPC with Protocol Buffers for communication. See `src/main/proto/raft.proto` for the complete API definition including:
- Vote requests and responses
- Append entries for heartbeat and log replication
- Client operation handling

## Port Configuration

- **Python services**: 5001-5005
- **Java services**: 60051-60055

## Acknowledgments

This implementation was developed with assistance from GPT-4.0 for understanding distributed systems concepts and Raft consensus algorithm best practices.


