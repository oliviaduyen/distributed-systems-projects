FROM python:3.10-slim

WORKDIR /app

# Install dependencies
RUN pip install grpcio grpcio-tools

# Copy proto file and source code
COPY . .

# Generate gRPC code at build time
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. two_phase_commit.proto

# Expose default gRPC ports (optional if using docker-compose networking)
EXPOSE 50051 50052 50053 50054 50055

# Default command for coordinator (can be overridden in docker-compose.yml)
CMD ["python", "coordinator.py"]
