# Implementation: Parallel Processing via Virtual Thread Hand-off

Goal: Eliminate 10s timeouts by processing Kafka records in parallel using Java 21 Virtual Threads, capped at 100 concurrent tasks for stability.

## 1. Modify ProcessorApp.java
- [ ] **Replace the fixed `executor` with a `VirtualThreadPerTaskExecutor`.**
  - Path: `processor-service/src/main/java/com/example/processor/ProcessorApp.java` (Line 34)
  - Change: `private final ExecutorService executor = Executors.newFixedThreadPool(2, Thread.ofVirtual().factory());` 
    to `private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();`
- [ ] **Add a Concurrency Cap (Semaphore).**
  - Path: `processor-service/src/main/java/com/example/processor/ProcessorApp.java`
  - Define: `private final java.util.concurrent.Semaphore semaphore = new java.util.concurrent.Semaphore(100);`
- [ ] **Update `runConsumer` method to offload work with explicit backpressure.**
  - Path: `processor-service/src/main/java/com/example/processor/ProcessorApp.java` (Line 83)
  - **Pattern**: Acquire the semaphore *before* submitting to the executor. This blocks the main Kafka consumer thread when the pod is at capacity, providing natural backpressure to the broker.
  - Implementation:
    ```java
    for (ConsumerRecord<String, String> record : records) {
        // Block the consumer poll loop if 100 tasks are already in flight
        semaphore.acquire(); 
        
        executor.submit(() -> {
            try {
                processor.accept(record);
            } finally {
                // Release when the work is complete to allow the next poll() to proceed
                semaphore.release();
            }
        });
    }
    ```

## 2. Verification
- [ ] **Rebuild the processor service**: `mvn clean package -DskipTests`
- [ ] **Restart the services**: `./run-demo.sh`
- [ ] **Run the load test**: `python3 test-bridge.py`
- [ ] **Verify results**: Confirm that 100 concurrent requests complete without 10s timeouts.

## Notes
- **Backpressure**: This pattern is superior to queuing tasks internally. If processing lags, the consumer thread stops calling `poll()`, signaling Kafka to slow down or rebalance.
- **Memory Safety**: By blocking the submit loop, we avoid creating millions of pending task objects in the JVM heap if Kafka has a massive backlog.
- **Partition Agnostic**: This approach provides immediate parallelism without needing to increase Kafka partition counts.
- **Ordering**: Ordering within a partition is no longer guaranteed. This is acceptable for this Correlation ID-based bridge.
