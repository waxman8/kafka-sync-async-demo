# Kafka Sync-Async Bridge Demo

This project demonstrates how to bridge synchronous HTTP requests with an asynchronous Kafka processing pipeline using **Java 21 Virtual Threads** and a **Correlation Map**.

## The Challenge
In many microservices architectures, a user makes a synchronous request (e.g., via a REST API) that triggers a long-running or multi-stage asynchronous process. Traditionally, this required complex polling or WebSockets. 

## The Solution: Virtual Thread Bridge
With Java 21, we can "block" a lightweight Virtual Thread without significant overhead. The `gateway-service` holds the HTTP request open while the message traverses through multiple Kafka topics.

### Architecture Flow
```mermaid
sequenceDiagram
    participant Client
    participant Gateway as Gateway Service
    participant Processor as Processor Service (x2)
    participant Kafka

    Client->>Gateway: POST /request (Sync)
    Note over Gateway: Generate correlationId<br/>Store Future in Map
    Gateway->>Kafka: Produce to topic_A (headers: corrId, replyTopic)
    Gateway-->>Gateway: Virtual Thread blocks on future.get()
    
    Kafka->>Processor: Consume from topic_A
    Note over Processor: Step 1 Processing
    Processor->>Kafka: Produce to topic_B (headers: corrId, replyTopic)
    
    Kafka->>Processor: Consume from topic_B
    Note over Processor: Step 2 Processing
    Processor->>Kafka: Produce to [replyTopic] (headers: corrId, result)
    
    Kafka->>Gateway: Consume from [replyTopic]
    Note over Gateway: Extract correlationId<br/>Complete Future in Map
    Gateway-->>Gateway: Virtual Thread unblocks
    Gateway->>Client: 200 OK (Response Data)
```

1. **Gateway** receives `POST /request`.
2. **Gateway** creates a `CompletableFuture`, generates a `correlationId`, and publishes to `topic_A`.
3. **Gateway** thread blocks on `future.get(timeout)`.
4. **Processor (Instance 1/2)** consumes from `topic_A` -> publishes to `topic_B`.
5. **Processor (Instance 1/2)** consumes from `topic_B` -> publishes to the specific `replyTopic` for that Gateway instance.
6. **Gateway** consumes the response, finds the matching `CompletableFuture` by `correlationId`, and completes it.
7. **Gateway** Virtual Thread wakes up and returns the result to the user.

## Tech Stack
- **Java 21**: Virtual Threads (`Thread.ofVirtual().factory()`).
- **Javalin**: Lightweight web framework.
- **Kafka**: Message broker for the async pipeline.
- **Maven**: Dependency management and build.
- **Docker**: For running Kafka and multi-instance processor services.

## Key Design Patterns
- **Correlation Identifier**: Carried in Kafka headers to match requests with responses.
- **Dynamic Reply Topics**: Each Gateway instance creates its own reply topic (e.g., `responses-node-1`) to ensure the response finds the exact pod holding the pending request in memory.
- **Scatter-Gather Bridge**: The `RequestTracker` acts as the gathering point for the asynchronous result.

## Project Structure
- `gateway-service/`: The entry point and sync-async bridge.
- `processor-service/`: The dummy worker nodes (Stage 1 and Stage 2).
- `docker-compose.yml`: Infrastructure setup.
- `todo.md`: Active implementation progress.

## Getting Started

### Prerequisites
- **Java 21**
- **Maven**
- **Docker & Docker Compose**
- **Python 3** (for the test script)

### Running the Demo
1. **Build and Start**: Run the orchestration script:
   ```bash
   chmod +x run-demo.sh
   ./run-demo.sh
   ```
   This will build the Maven project, start Kafka in Docker, and launch the Gateway and two Processor instances in the background.

2. **Run the Load Test**:
   ```bash
   pip install requests # if needed
   python3 test-bridge.py
   ```
   The test script sends 10 concurrent requests to the Gateway.

3. **Check the Logs**:
   Logs are captured in the `logs/` directory:
   - `logs/gateway.log`
   - `logs/processor-1.log`
   - `logs/processor-2.log`

4. **Stop the Demo**:
   Press `Ctrl+C` in the terminal where `./run-demo.sh` is running. It will kill the background processes and shut down the Docker containers.

## How it works (Deep Dive)
- **Virtual Threads**: Javalin is configured to use a Jetty ThreadPool that creates a new Virtual Thread for every incoming request.
- **Blocking with `future.get()`**: Even though the thread is "blocked" waiting for Kafka, it's a virtual thread, so it's unmounted from the carrier thread, allowing the CPU to handle other requests.
- **Header Propagation**: The `replyTopic` and `correlationId` are passed as Kafka headers through every stage of the pipeline.
