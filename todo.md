# Implementation Todo List - Kafka Sync-Async Bridge

- [ ] **Phase 1: Project Foundation**
    - [ ] Initialize Maven parent POM with shared dependencies (Javalin, Kafka, Jackson, SLF4J, Lombok)
    - [ ] Create `gateway-service` module
    - [ ] Create `processor-service` module
    - [ ] Create `docker-compose.yml` for Kafka (Bitnami/Kraft)

- [ ] **Phase 2: Gateway Service (The Sync-Async Bridge)**
    - [ ] Configure Javalin to use Java 21 Virtual Thread Pool
    - [ ] Implement `RequestTracker` (ConcurrentHashMap + CompletableFuture)
    - [ ] Create Kafka Producer with JSON serialization
    - [ ] Implement unique `replyTopic` generation (e.g., `responses-${UUID}`)
    - [ ] Implement Kafka Consumer for `replyTopic` that completes futures in `RequestTracker`
    - [ ] Create POST `/process` endpoint that blocks on `future.get()`

- [ ] **Phase 3: Processor Service (The Async Pipeline)**
    - [ ] Implement Kafka Consumer for `topic_A`
    - [ ] Implement Step 1 logic: Process `A` -> Produce to `topic_B` (Forward headers)
    - [ ] Implement Kafka Consumer for `topic_B`
    - [ ] Implement Step 2 logic: Process `B` -> Produce to `replyTopic` from header

- [ ] **Phase 4: Orchestration & Testing**
    - [ ] Add structured logging with Correlation IDs across both services
    - [ ] Create `run-demo.sh` to build and start the cluster (1 Gateway, 2 Processors)
    - [ ] Create a test script (Python or Bash) to fire concurrent requests and verify responses
    - [ ] Validate timeout handling in the Gateway
