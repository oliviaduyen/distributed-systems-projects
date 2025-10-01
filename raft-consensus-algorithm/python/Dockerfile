FROM python:3.12-slim

# Install system dependencies
RUN apt-get update && apt-get install -y \
    git \
    curl \
    unzip \
    build-essential \
    && apt-get clean

# Install grpcio tools
RUN pip install grpcio grpcio-tools

# Set working directory
WORKDIR /app

# Copy everything into the container
COPY . .

# Compile the proto file inside Docker
RUN python -m grpc_tools.protoc \
    -I. \
    --python_out=. \
    --grpc_python_out=. \
    raft.proto

# Run the Raft node
CMD ["python", "raft_node.py"]
