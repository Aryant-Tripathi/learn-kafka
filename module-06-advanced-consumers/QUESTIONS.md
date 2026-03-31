# Module 06 - Questions: Advanced Consumer Patterns

## Conceptual Questions

### Q1. Seek Operations (Medium)
Explain the difference between `seekToBeginning()`, `seekToEnd()`, `seek(offset)`, and `offsetsForTimes()`. For each, describe a real-world scenario where you would use it.

**Expected Answer:**
- `seekToBeginning()`: Moves to offset 0 (or earliest retained). Use for full data replay after a bug fix.
- `seekToEnd()`: Moves to the high-water mark. Use when deploying a new consumer that should only process new messages.
- `seek(offset)`: Moves to a specific offset. Use to resume from a checkpoint stored externally.
- `offsetsForTimes()`: Finds the offset for a given timestamp. Use to replay the last N hours of data (e.g., "reprocess everything since the bug was introduced at 2pm").

---

### Q2. subscribe() vs assign() (Medium)
Compare `subscribe()` and `assign()` for partition assignment. Under what circumstances would you choose manual assignment over automatic?

**Expected Answer:** `subscribe()` uses the group coordinator for automatic partition assignment with rebalancing. `assign()` bypasses the coordinator entirely -- no rebalancing, no automatic failover. Choose `assign()` when: (1) you need stable partition assignment without rebalancing overhead, (2) you are building a replay tool that reads specific partitions, (3) you want a standby consumer that reads all partitions for caching without being part of a consumer group, or (4) you need to consume from specific offsets in a batch ETL job.

---

### Q3. Poison Pill Handling (Medium)
What is a "poison pill" in Kafka and why does it cause an infinite loop? Describe three approaches to handle it.

**Expected Answer:** A poison pill is a message that cannot be deserialized, causing a `DeserializationException` on every `poll()`. Since the offset is not committed, the consumer retries the same message forever. Solutions: (1) `ErrorHandlingDeserializer` wraps the deserializer and returns null/error object instead of throwing. (2) `CommonLoggingErrorHandler` logs the error and skips the record. (3) `DeadLetterPublishingRecoverer` sends the raw bytes to a DLT and advances the offset.

---

### Q4. Blocking vs Non-Blocking Retry (Hard)
Compare blocking retry and non-blocking retry (retry topics). What are the trade-offs in terms of ordering, throughput, complexity, and resource usage?

**Expected Answer:**
- **Blocking retry**: Retries in-place before processing the next record. Preserves partition ordering but blocks the consumer, increasing lag. Simple implementation but can hit `max.poll.interval.ms` timeout with long backoffs.
- **Non-blocking retry**: Sends failed messages to retry topics and continues processing. Does NOT preserve ordering (retried message arrives later). Higher throughput since the main consumer is never blocked. More complex: creates extra topics, extra consumers, and more offset management. Better for high-throughput systems where ordering is not critical.

---

### Q5. DLT Design (Medium)
What metadata should a dead letter topic message contain? Why is it important to include the original topic, partition, and offset?

**Expected Answer:** DLT messages should contain: the original key/value, exception class and message, stack trace, original topic, partition, offset, and timestamp. The original topic/partition/offset are critical for: (1) identifying where the message came from for debugging, (2) replaying the message by seeking to that offset in the source topic, (3) correlating with other messages in the same partition, and (4) auditing which messages failed and when.

---

### Q6. Pause/Resume (Medium)
Why would you use `consumer.pause()` instead of just stopping the poll loop? What happens to the consumer group membership when a consumer is paused?

**Expected Answer:** Stopping the poll loop causes the consumer to be evicted from the group after `max.poll.interval.ms`, triggering a rebalance. `pause()` keeps the consumer in the group (heartbeats continue via the background thread, and `poll()` still returns -- just with empty records for paused partitions). The consumer retains its partition assignment. This is useful for: circuit breakers, rate limiting, and temporary downstream unavailability.

---

### Q7. Consumer Thread Safety (Easy)
Why is KafkaConsumer not thread-safe? What is the one method that IS safe to call from another thread, and what is it used for?

**Expected Answer:** KafkaConsumer is not thread-safe because it maintains internal state (buffers, sequence numbers, fetch positions) that would be corrupted by concurrent access. The client library explicitly checks for concurrent access and throws `ConcurrentModificationException`. The one thread-safe method is `wakeup()`, which causes the next blocking call (typically `poll()`) to throw `WakeupException`. This is used for graceful shutdown: a shutdown hook calls `wakeup()` from another thread, the poll loop catches `WakeupException`, and the consumer closes cleanly.

---

### Q8. Consumer Lag (Easy)
What is consumer lag and why is it the most important consumer metric? How would you detect whether lag is caused by slow processing vs slow fetching?

**Expected Answer:** Consumer lag = latest offset in partition minus the consumer's committed offset. It represents how far behind the consumer is. It is the most important metric because growing lag means the consumer cannot keep up, leading to stale data. To distinguish causes: check `poll-idle-ratio-avg` -- if low (< 0.5), the consumer spends most time processing (slow processing). If high but lag is growing, check `fetch-latency-avg` for network issues. Also check `records-consumed-rate` vs the produce rate.

---

## Hands-On Questions

### H1. Implement Seek to Timestamp (Medium)
Write a consumer that accepts a timestamp via a REST endpoint and seeks all assigned partitions to that timestamp. Consume and log the first 10 messages after the seek.

**Verification:** Send 100 messages over a 10-minute window. Seek to a timestamp in the middle and verify you get messages from that point forward.

---

### H2. Implement @RetryableTopic (Easy)
Create a consumer with `@RetryableTopic` that:
- Retries 3 times with exponential backoff (1s, 2s, 4s)
- Routes exhausted messages to a DLT
- Has a `@DltHandler` that logs the failed message and all its headers

Send a message that always fails processing and verify it appears in each retry topic and finally in the DLT.

---

### H3. Build a Custom Error Handler (Medium)
Create a `CommonErrorHandler` that:
- Treats `NullPointerException` as non-retriable (goes straight to DLT)
- Treats `TimeoutException` as retriable (3 retries with 2s backoff)
- Logs the exception type and record metadata for every error
- Publishes to DLT after retry exhaustion

Test by throwing different exception types from your listener.

---

### H4. Manual Partition Assignment with Replay (Hard)
Build a replay tool that:
1. Accepts a topic name, partition number, start offset, and end offset via REST
2. Uses `assign()` to manually assign the specific partition
3. Seeks to the start offset
4. Reads and logs all records until the end offset
5. Stops the consumer after reaching the end offset

This is a common operational tool for debugging production issues.

---

### H5. Pause/Resume with Health Check (Medium)
Implement a consumer that:
1. Calls an external health check endpoint before processing each batch
2. If the health check fails, pauses all assigned partitions
3. Periodically checks health (every 10s) while paused
4. Resumes when health check passes

Expose pause/resume state via a REST endpoint.

---

## Challenge Problems

### C1. Non-Blocking Retry with Manual Topology (Hard)
Instead of using `@RetryableTopic`, manually implement non-blocking retry:
1. Create a main consumer for `orders`
2. On failure, produce to `orders-retry-1` with a header `retry-after` set to `System.currentTimeMillis() + 5000`
3. Create a retry consumer for `orders-retry-1` that checks the `retry-after` header and pauses the partition until the delay has elapsed
4. On second failure, produce to `orders-retry-2` with a longer delay
5. On third failure, produce to `orders-dlt`

This teaches you what `@RetryableTopic` does under the hood.

---

### C2. Exactly-Once Consumer-to-Database (Hard)
Implement a consumer that writes to a relational database with exactly-once guarantees:

1. Consume from `events` topic
2. Write each event to a `processed_events` table
3. Store the Kafka offset in a `consumer_offsets` table within the SAME database transaction
4. On startup, query `consumer_offsets` to determine where to seek
5. Do NOT use Kafka's consumer offset commit at all -- rely entirely on the database

This pattern is used when you need exactly-once delivery to an external system.

---

### C3. Consumer Monitoring Dashboard (Hard)
Build a REST API that exposes real-time consumer metrics:

1. `/api/metrics/lag` -- Current lag per partition (use `AdminClient.listConsumerGroupOffsets()` and `endOffsets()`)
2. `/api/metrics/throughput` -- Messages consumed per second (rolling 1-minute window)
3. `/api/metrics/errors` -- Error count by exception type (rolling 5-minute window)
4. `/api/metrics/health` -- Overall consumer health: HEALTHY (lag stable/decreasing), DEGRADED (lag growing slowly), CRITICAL (lag growing fast or consumer stopped)

Bonus: Add a simple HTML page that polls these endpoints and displays a dashboard.
