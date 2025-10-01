# Distributed Systems Projects

This repository contains implementations of fundamental distributed systems algorithms and protocols.

## Projects

### 1. Two-Phase Commit System
**Location:** `two-phase-commit-system/`

A distributed transaction protocol implementation using gRPC with both Python and Java components. The Two-Phase Commit (2PC) protocol ensures atomic transaction processing across multiple distributed participants.

**Features:**
- Coordinator-Participant architecture
- Vote phase and decision phase implementation
- Docker containerization for easy deployment
- Multi-language support (Python & Java)

### 2. Raft Consensus Algorithm
**Location:** `raft-consensus-algorithm/`

A simplified implementation of the Raft consensus algorithm featuring leader election and log replication mechanisms. This implementation demonstrates distributed consensus in fault-tolerant systems.

**Features:**
- Leader election protocol
- Log replication mechanism
- Client request handling
- Docker containerization
- Multi-language support (Python & Java)

## Requirements

- Docker and Docker Compose
- Java 8+ (for Java components)
- Python 3.x (for Python components)
- Available ports as specified in each project's documentation

## Getting Started

Each project contains its own detailed README with specific build and deployment instructions. Navigate to the respective project directory for more information.

## Architecture

Both projects demonstrate key concepts in distributed systems:
- **Fault tolerance**
- **Consensus mechanisms**
- **Distributed coordination**
- **Transaction processing**
- **Network communication protocols**

## External References

These implementations were developed with assistance from GPT-4.0 as a reference for understanding distributed systems concepts and best practices.