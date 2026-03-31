# Module 02 - Producers: Questions and Assignments

## Conceptual Questions

### Q1. Producer Internal Pipeline (Difficulty: Easy)

**Question:** Describe the internal steps that occur when `producer.send(record)` is called. What components does the record pass through before reaching the broker?

<details>
<summary>Hint</summary>
Think about: Interceptor -> Serializer -> Partitioner -> RecordAccumulator -> Sender Thread -> Broker
</details>

---

### Q2. acks Trade-offs (Difficulty: Easy)

**Question:** Compare `acks=0`, `acks=1`, and `acks=all`. For each, describe the durability guarantee, throughput impact, and a real-world use case where it would be appropriate.

<details>
<summary>Hint</summary>
Think about what happens if the leader crashes right after writing but before replication completes for each acks setting.
</details>

---

### Q3. Sticky Partitioner (Difficulty: Medium)

**Question:** What problem does the Sticky Partitioner (introduced in Kafka 2.4) solve compared to Round-Robin for null-key messages? How does it improve performance?

<details>
<summary>Hint</summary>
Consider what happens with batching when every record with a null key goes to a different partition vs. staying on one partition until the batch is full.
</details>

---

### Q4. Idempotent Producer Internals (Difficulty: Medium)

**Question:** Explain how the idempotent producer prevents duplicate messages. What are PID and sequence numbers? What happens when a producer restarts?

<details>
<summary>Hint</summary>
The broker keeps a map of (PID, partition) -> last sequence number. Think about what happens when a retry sends the same sequence number.
</details>

---

### Q5. Ordering and In-Flight Requests (Difficulty: Medium)

**Question:** Why can `max.in.flight.requests.per.connection > 1` cause out-of-order messages without idempotence? How does enabling idempotence fix this for values up to 5?

<details>
<summary>Hint</summary>
Imagine two in-flight requests: Request 1 fails, Request 2 succeeds, then Request 1 is retried. Without idempotence, what order do they appear in the log?
</details>

---

### Q6. Batching Configuration (Difficulty: Easy)

**Question:** What is the relationship between `batch.size` and `linger.ms`? When is a batch sent? What happens if `linger.ms=0` but records arrive very fast?

<details>
<summary>Hint</summary>
A batch is sent when EITHER batch.size is reached OR linger.ms expires. Even with linger.ms=0, the Sender thread has a processing loop, so records arriving during that loop can be batched together.
</details>

---

### Q7. Buffer Memory Backpressure (Difficulty: Medium)

**Question:** What happens when the RecordAccumulator's buffer is full (`buffer.memory` exhausted)? How do `buffer.memory` and `max.block.ms` work together?

<details>
<summary>Hint</summary>
The normally-async `send()` call starts blocking. If it blocks for more than max.block.ms, an exception is thrown.
</details>

---

### Q8. Compression Trade-offs (Difficulty: Easy)

**Question:** Why is compression applied per batch rather than per message? Compare gzip, snappy, lz4, and zstd in terms of compression ratio, CPU usage, and recommended use cases.

<details>
<summary>Hint</summary>
Batch-level compression allows the algorithm to find patterns across multiple messages, which is far more efficient than compressing each message individually.
</details>

---

### Q9. Interceptor vs Callback (Difficulty: Medium)

**Question:** What is the difference between a `ProducerInterceptor` and a `Callback`? When would you use each? Can an interceptor modify the record?

<details>
<summary>Hint</summary>
Interceptors are global (all sends), callbacks are per-send. Interceptors can modify records in onSend(). Think about cross-cutting concerns like logging and metrics.
</details>

---

### Q10. delivery.timeout.ms vs retries (Difficulty: Hard)

**Question:** How do `retries`, `retry.backoff.ms`, and `delivery.timeout.ms` interact? If you set `retries=3`, `retry.backoff.ms=1000`, and `delivery.timeout.ms=5000`, what is the maximum number of retry attempts that can actually happen?

<details>
<summary>Hint</summary>
The total time across all attempts (including backoff) must fit within delivery.timeout.ms. Calculate: initial attempt + (retry.backoff.ms * retries) + time for each attempt. If this exceeds delivery.timeout.ms, fewer retries will occur.
</details>

---

## Hands-On Coding Assignments

### Assignment 1: Custom JSON Serializer (Difficulty: Easy)

**Task:** Implement a custom serializer for the `OrderEvent` model that:
1. Serializes the object to JSON bytes using Jackson
2. Handles null values gracefully
3. Throws `SerializationException` on failure
4. Logs the serialized byte size for monitoring

**Acceptance Criteria:**
- The serializer implements `org.apache.kafka.common.serialization.Serializer<OrderEvent>`
- All three lifecycle methods are implemented (`configure`, `serialize`, `close`)
- Write a test that serializes an OrderEvent and deserializes it back

---

### Assignment 2: Custom Partitioner (Difficulty: Medium)

**Task:** Implement a custom partitioner that:
1. Routes all records with keys starting with `"priority-"` to partition 0
2. Routes all records with keys starting with `"bulk-"` to the last partition
3. Falls back to murmur2 hash partitioning for all other keys
4. Handles null keys by using round-robin

**Acceptance Criteria:**
- The partitioner implements `org.apache.kafka.clients.producer.Partitioner`
- It is registered in the producer config
- Write a test verifying routing logic for each scenario

---

### Assignment 3: Benchmark Different acks Settings (Difficulty: Medium)

**Task:** Write a benchmarking program that:
1. Sends 10,000 messages with `acks=0`
2. Sends 10,000 messages with `acks=1`
3. Sends 10,000 messages with `acks=all`
4. Measures and reports: total time, throughput (msg/sec), average latency per message

**Acceptance Criteria:**
- Use `System.nanoTime()` for accurate measurements
- Print a comparison table at the end
- Send the same message content across all three benchmarks
- Include both async and sync send benchmarks

---

### Assignment 4: Producer with Callbacks and Error Handling (Difficulty: Easy)

**Task:** Create a producer service that:
1. Sends messages asynchronously with callbacks
2. Logs success metadata (topic, partition, offset, timestamp)
3. Handles errors by writing failed messages to a "dead letter" collection
4. Implements retry logic for transient failures
5. Exposes a REST endpoint to trigger sends

**Acceptance Criteria:**
- Failed messages are stored in an in-memory list
- A REST endpoint returns the dead letter list
- Success count and failure count are tracked as metrics

---

### Assignment 5: Producer Interceptor for Tracing (Difficulty: Medium)

**Task:** Implement a `ProducerInterceptor` that:
1. In `onSend()`: Adds a `correlation-id` header (UUID) and a `send-timestamp` header
2. In `onAcknowledgement()`: Calculates and logs the end-to-end latency
3. Maintains a running average of send latencies
4. Exposes the average latency via a static getter

**Acceptance Criteria:**
- The interceptor is registered in producer config
- Headers are visible when consuming the messages
- Average latency is calculated correctly
- Thread safety is maintained for the latency tracking

---

## Challenge Problems

### Challenge 1: Design a High-Throughput Producer (Difficulty: Hard)

**Problem:** Design and implement a producer system that can achieve maximum throughput for sending 1 million small messages (100 bytes each) to a topic with 12 partitions.

**Requirements:**
- Tune all relevant producer configurations with justification for each value
- Implement message generation in a multi-threaded fashion
- Measure and report: total throughput, P99 latency, CPU usage
- Compare single-producer vs multiple-producer-instance performance
- Document your findings

**Evaluation Criteria:**
- Achieved throughput (target: >100K msg/sec on a single machine)
- Configuration choices are well-justified
- Code is clean and well-documented
- Measurements are accurate and reproducible

---

### Challenge 2: Implement Exactly-Once Producer (Difficulty: Hard)

**Problem:** Implement a transactional producer system that guarantees exactly-once delivery across two topics.

**Requirements:**
- Configure the transactional producer correctly
- Implement a service that reads orders from a REST endpoint and atomically writes:
  - An `order-event` to the `orders` topic
  - An `inventory-update` to the `inventory` topic
- If either write fails, both must be rolled back
- Handle `ProducerFencedException` (zombie producer scenario)
- Write tests proving that messages are atomic (both present or neither)

**Evaluation Criteria:**
- Transaction configuration is correct
- Error handling covers all transactional edge cases
- Tests demonstrate atomicity
- Documentation explains the exactly-once guarantees and limitations

---

### Challenge 3: Adaptive Producer with Dynamic Configuration (Difficulty: Hard)

**Problem:** Build a "smart" producer that dynamically adjusts its configuration based on observed performance metrics.

**Requirements:**
- Monitor: send latency, error rate, buffer utilization
- If error rate exceeds 5%: increase `retry.backoff.ms` and reduce `batch.size`
- If buffer utilization exceeds 80%: reduce `linger.ms` to flush faster
- If latency is low and error rate is low: increase `batch.size` and `linger.ms` for better throughput
- Log all configuration changes
- Expose a REST endpoint showing current config and metrics

**Evaluation Criteria:**
- Monitoring logic is correct and thread-safe
- Configuration changes are applied without producer restart (where possible)
- The system is stable (no oscillation between configs)
- Edge cases are handled (e.g., what if all metrics are bad simultaneously)

**Hint:** Some producer configs cannot be changed at runtime. You may need to create a new `KafkaProducer` instance with updated configs. Consider `DefaultKafkaProducerFactory.reset()` in Spring Kafka.
