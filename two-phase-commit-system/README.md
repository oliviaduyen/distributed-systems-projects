# Two-Phase Commit Protocol Implementation

A distributed transaction protocol implementation using gRPC with both Python and Java components. This project demonstrates the Two-Phase Commit (2PC) protocol for ensuring atomic transaction processing across multiple distributed participants.

## Overview

The Two-Phase Commit protocol consists of two phases:
1. **Vote Phase**: Coordinator requests all participants to vote on a transaction
2. **Decision Phase**: Based on votes, coordinator makes a global commit/abort decision

## Architecture

- **Coordinator**: Manages the transaction and coordinates with participants
- **Participants**: Execute local operations and vote on transactions
- **gRPC Communication**: Protocol Buffers for efficient inter-service communication

## Prerequisites

- Docker and Docker Compose
- Ensure ports 50051-50055 and 60051-60056 are available

## Build and Deployment

### Step 1: Build Docker Images
Navigate to the project directory and build the containers:
```bash
docker-compose build --no-cache
```

### Step 2: Start Vote Phase Components
Start the Python coordinator and participants for the voting phase:
```bash
docker-compose up -d coordinator participant1 participant2 participant3 participant4 participant5
```

### Step 3: Start Decision Phase Components
Start the Java coordinator and participants for the decision phase:
```bash
docker-compose up -d javacoordinator javaparticipant1 javaparticipant2 javaparticipant3 javaparticipant4 javaparticipant5
```

### Step 4: Monitor Logs
View real-time logs from all containers:
```bash
docker-compose logs -f
```

## Project Structure

```
two-phase-commit-system/
├── src/main/java/          # Java implementation
├── python/                 # Python implementation
├── src/main/proto/         # Protocol Buffer definitions
├── docker-compose.yml      # Container orchestration
├── Dockerfile             # Container configuration
└── README.md              # This file
```

## Protocol Buffer Schema

The system uses gRPC with Protocol Buffers for communication. See `src/main/proto/two_phase_commit.proto` for the complete API definition.

## Port Configuration

- **Python services**: 50051-50055
- **Java services**: 60051-60056

## Acknowledgments

This implementation was developed with assistance from GPT-4.0 for understanding distributed systems concepts and best practices.


