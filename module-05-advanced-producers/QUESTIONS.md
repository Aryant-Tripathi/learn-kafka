# Module 05 - Questions: Advanced Producer Patterns

## Conceptual Questions

### Q1. Idempotent Producer Internals (Medium)
Explain how the broker uses Producer ID (PID) and sequence numbers to deduplicate messages. What happens when:
- A message arrives with `seq == expected_seq`?
- A message arrives with `seq < expected_seq`?
- A message arrives with `seq > expected_seq`?

**Expected Answer:** The broker maintains expected sequence numbers per `<PID, TopicPartition>`. If `seq == expected`, it accepts the message and increments. If `seq < expected`, it recognizes a duplicate and returns success without writing. If `seq > expected`, it returns `OutOfOrderSequenceException` because a message was lost.

---

### Q2. Idempotent vs Transactional (Medium)
What are the limitations of an idempotent producer that a transactional producer overcomes? Why would you choose one over the other?

**Expected Answer:** Idempotent producers prevent duplicates within a single session and single partition, but they cannot survive restarts (PID changes), cannot atomically write to multiple partitions, and cannot coordinate with consumer offset commits. Transactional producers solve all three via `transactional.id`, multi-partition atomic writes, and `sendOffsetsToTransaction()`. Use idempotent when you only need simple dedup; use transactional for EOS or multi-partition atomicity.

---

### Q3. Zombie Fencing (Hard)
Describe the zombie fencing mechanism in Kafka transactions. What is the "epoch" and how does it prevent split-brain scenarios?

**Expected Answer:** When a new producer instance starts with the same `transactional.id`, the Transaction Coordinator increments the epoch and aborts any pending transactions from the old instance. The old producer (zombie) receives `ProducerFencedException` on its next operation and must shut down. The epoch is a monotonically increasing number stored in `__transaction_state` that identifies the "current" valid instance of a transactional producer. Brokers reject produce requests with stale epochs.

---

### Q4. Isolation Levels (Medium)
Explain the difference between `read_uncommitted` and `read_committed` isolation levels. What is the Last Stable Offset (LSO)?

**Expected Answer:** `read_uncommitted` shows all messages including those in open or aborted transactions. `read_committed` only shows messages from committed transactions. The LSO is the offset of the first message belonging to an open transaction -- consumers with `read_committed` cannot read beyond the LSO. This means a long-running open transaction can block consumers from seeing newer committed messages.

---

### Q5. linger.ms Trade-off (Easy)
What is the trade-off when increasing `linger.ms`? When would you set it to 0 vs 50ms?

**Expected Answer:** Higher `linger.ms` allows the producer to accumulate more messages per batch, improving throughput and compression ratios, but adds latency to individual messages. Set to 0 for low-latency use cases (real-time dashboards, alerts). Set to 50ms or higher for high-throughput pipelines (log aggregation, ETL) where slight delay is acceptable.

---

### Q6. Ordering and In-Flight Requests (Hard)
Why does setting `max.in.flight.requests.per.connection` > 1 without idempotency risk message reordering? How does idempotency fix this for values up to 5?

**Expected Answer:** Without idempotency, if request 1 fails and request 2 succeeds, the retry of request 1 writes after request 2 in the log -- resulting in out-of-order messages. With idempotency, the broker uses sequence numbers to detect this: it buffers request 2 until request 1 arrives, then writes both in order. This works for up to 5 in-flight requests (the broker's buffer limit for reordering).

---

### Q7. delivery.timeout.ms (Easy)
How does `delivery.timeout.ms` relate to `retries`, `retry.backoff.ms`, and `request.timeout.ms`?

**Expected Answer:** `delivery.timeout.ms` is the upper bound on the total time from `send()` to either success or permanent failure. The producer retries within this window, each attempt waiting up to `request.timeout.ms` for a response, with `retry.backoff.ms` between attempts. Even if `retries` is set high, the producer stops retrying once `delivery.timeout.ms` is exhausted. The relationship is: `delivery.timeout.ms >= request.timeout.ms + retry.backoff.ms`.

---

### Q8. Kafka Headers (Easy)
What are Kafka record headers used for? Name three common use cases and explain why headers are preferred over embedding metadata in the message value.

**Expected Answer:** Headers are key-value metadata pairs (`String` key, `byte[]` value) attached to records. Common uses: (1) correlation/trace IDs for distributed tracing, (2) content type or schema version for deserialization, (3) retry counts for DLT processing. Headers are preferred over message values because: they can be read without deserializing the value, they do not affect partitioning, and they decouple metadata from business payload.

---

## Hands-On Questions

### H1. Configure an Idempotent Producer (Easy)
Write the minimum Spring Boot `application.yml` configuration to enable an idempotent producer. Verify that `acks` is automatically set to `all`.

**Hint:** You need `enable.idempotence: true` in the producer properties. Start the application and check the logs for `acks = -1` (which means `all`).

---

### H2. Implement Transactional Multi-Topic Write (Medium)
Write a method that uses `KafkaTemplate.executeInTransaction()` to atomically send an order to `orders` topic and a notification to `notifications` topic. Verify that if the second send fails (e.g., bad serialization), the first is also rolled back.

**Verification:** Consume both topics with `isolation.level=read_committed`. Deliberately throw an exception after the first send and verify that nothing appears on either topic.

---

### H3. Add Custom Headers (Easy)
Write a producer that sends a message with the following headers:
- `correlation-id`: a random UUID
- `source-system`: "order-service"
- `timestamp`: the current epoch millis as a string

Consume the message and print all headers.

---

### H4. Measure Batching Efficiency (Medium)
Create a producer that sends 10,000 messages to a single partition. Run it twice:
1. With `linger.ms=0` (default)
2. With `linger.ms=50`

Use JMX or Spring Boot Actuator to compare `records-per-request-avg` between the two runs.

**Expected observation:** Run 2 should show significantly higher records per request.

---

### H5. Implement Exponential Backoff Retry (Hard)
Implement a producer wrapper that retries failed sends with exponential backoff (100ms, 200ms, 400ms, 800ms) up to 4 attempts. After all retries are exhausted, send the message to a dead letter topic.

**Requirements:**
- Use `CompletableFuture` for async handling
- Add jitter (random 0-50ms) to each backoff
- Log each retry attempt with the delay

---

## Challenge Problems

### C1. EOS Pipeline (Hard)
Build a complete exactly-once consume-transform-produce pipeline:
- Read from `raw-events` topic
- Transform: parse JSON, add a `processed_at` timestamp field
- Write to `processed-events` topic
- Use `sendOffsetsToTransaction()` to commit consumer offsets in the same transaction

Verify by:
1. Processing 1000 messages
2. Killing the application mid-processing
3. Restarting and confirming no duplicates and no data loss in `processed-events`

---

### C2. Performance Tuning Challenge (Hard)
Start with default producer settings and send 1 million 1KB messages to a 3-partition topic. Measure baseline throughput. Then iteratively tune:
1. `linger.ms` (try 5, 20, 50, 100)
2. `batch.size` (try 32KB, 64KB, 128KB)
3. `compression.type` (try none, lz4, zstd)
4. `buffer.memory` (try 32MB, 64MB, 128MB)

Create a table of results showing the impact of each change. Find the optimal combination for your hardware.

---

### C3. Transaction Failure Scenarios (Hard)
Create a test suite that validates transactional producer behavior under failure conditions:

1. **Scenario A**: Producer crashes after `beginTransaction()` but before `commitTransaction()`. Verify the transaction times out and is aborted by the coordinator.
2. **Scenario B**: Two producers with the same `transactional.id` start simultaneously. Verify that one receives `ProducerFencedException`.
3. **Scenario C**: A consumer with `read_committed` does not see uncommitted messages. Start a long-running transaction, verify the consumer blocks at the LSO.

Document your observations for each scenario.
