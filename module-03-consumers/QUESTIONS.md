# Module 03 - Questions & Assignments

## Table of Contents

1. [Conceptual Questions](#1-conceptual-questions)
2. [Hands-On Assignments](#2-hands-on-assignments)
3. [Challenge Problems](#3-challenge-problems)

---

## 1. Conceptual Questions

### Q1: Consumer Group Partition Assignment
**Difficulty**: Easy

A topic has 6 partitions and a consumer group has 4 consumers. How are partitions distributed? What happens if a 5th consumer joins? What if a 7th consumer joins?

<details>
<summary>Hint</summary>
Each partition is assigned to exactly one consumer in the group. Think about what happens when consumers outnumber partitions.
</details>

<details>
<summary>Answer</summary>

With 6 partitions and 4 consumers (using RangeAssignor):
- Consumer 1: [P0, P1] (6/4 = 1, remainder 2 -> first 2 consumers get extra)
- Consumer 2: [P2, P3]
- Consumer 3: [P4]
- Consumer 4: [P5]

5th consumer joins: More even distribution (some consumers get 1, one gets 2).

7th consumer joins: 6 consumers get 1 partition each, 7th consumer is **idle** (no partition to assign). Adding more consumers beyond the partition count provides no additional parallelism.
</details>

---

### Q2: Auto-Commit Risks
**Difficulty**: Easy

Explain the data loss scenario with `enable.auto.commit=true`. Then explain the duplicate processing scenario. Which delivery semantic does auto-commit provide?

<details>
<summary>Hint</summary>
Think about the timing: auto-commit happens on a timer during poll(), not relative to your processing logic.
</details>

<details>
<summary>Answer</summary>

**Data loss scenario**:
1. Consumer polls records (offsets 0-9)
2. Auto-commit fires, commits offset 10
3. Consumer crashes while processing record 5
4. On restart, consumer resumes from offset 10 -- records 5-9 are lost

**Duplicate scenario**:
1. Consumer polls records (offsets 0-9)
2. Consumer processes all 10 records
3. Consumer crashes before auto-commit fires
4. On restart, consumer resumes from last committed offset (0) -- all 10 records reprocessed

Auto-commit provides neither clean at-most-once nor at-least-once. It is a "best effort" that can result in either data loss or duplicates depending on crash timing. Technically, it is closer to **at-most-once** because the most common failure mode (crash after commit, before full processing) causes data loss.
</details>

---

### Q3: commitSync vs commitAsync
**Difficulty**: Medium

When would you use `commitSync()` vs `commitAsync()`? What happens if `commitAsync()` fails? Why is it dangerous to retry `commitAsync()`?

<details>
<summary>Hint</summary>
Think about what happens if async commit for offset 100 fails, but a later async commit for offset 200 succeeds. What if you then retry the 100 commit?
</details>

<details>
<summary>Answer</summary>

**commitSync**: Blocks until the broker confirms. Use during shutdown, in `onPartitionsRevoked`, or when processing critical data where you cannot afford to lose the offset.

**commitAsync**: Non-blocking, returns immediately. Use during normal processing for higher throughput.

If `commitAsync()` fails silently, the next successful commit (for a higher offset) will effectively "catch up." This is safe.

**Why retrying commitAsync is dangerous**: If async commit for offset 100 fails, and you later successfully commit offset 200, then the retry of offset 100 succeeds -- you just moved the committed offset BACKWARDS from 200 to 100. On restart, records 100-199 would be reprocessed as duplicates.

**Best practice**: Use `commitAsync()` during normal processing (no retries). Use `commitSync()` before shutdown or rebalance as a final safety net.
</details>

---

### Q4: Rebalancing Impact
**Difficulty**: Medium

A consumer group with 3 consumers is processing a topic with 12 partitions (4 partitions each). Consumer 2 crashes. Describe what happens with (a) eager rebalancing and (b) cooperative rebalancing.

<details>
<summary>Hint</summary>
The key difference is: does everyone stop, or only the affected partitions?
</details>

<details>
<summary>Answer</summary>

**(a) Eager rebalancing (RangeAssignor/RoundRobin/StickyAssignor)**:
1. Group coordinator detects Consumer 2 is dead (no heartbeat for session.timeout.ms)
2. ALL 12 partitions are revoked from ALL consumers (Consumer 1 and 3 stop processing)
3. Assignment strategy runs: Consumer 1 gets 6 partitions, Consumer 3 gets 6 partitions
4. All consumers resume
5. **Total downtime**: All consumers stopped for the duration of the rebalance

**(b) Cooperative rebalancing (CooperativeStickyAssignor)**:
1. Group coordinator detects Consumer 2 is dead
2. Round 1: Only Consumer 2's 4 partitions need redistribution
3. Consumer 1 and Consumer 3 continue processing their existing 4 partitions each
4. The 4 orphaned partitions are assigned: 2 to Consumer 1, 2 to Consumer 3
5. **Total downtime**: Only Consumer 2's partitions had a gap; Consumer 1 and 3 never stopped
</details>

---

### Q5: `__consumer_offsets` Topic
**Difficulty**: Medium

What is the `__consumer_offsets` topic? What data does it store? What happens if it becomes unavailable? How is the group coordinator for a specific group determined?

<details>
<summary>Hint</summary>
It is a compacted internal topic with 50 partitions by default.
</details>

<details>
<summary>Answer</summary>

`__consumer_offsets` is an **internal Kafka topic** that stores:
- Committed offsets: `(group_id, topic, partition) -> offset`
- Consumer group metadata: member list, assignments, generation ID

It has **50 partitions** by default and uses **log compaction** (keeps only the latest value per key).

If unavailable: consumers cannot commit offsets or join groups. Existing consumers continue processing (in-memory offsets still work) but new consumers cannot start, and rebalances fail.

Group coordinator determination: `hash(group.id) % 50` determines which partition of `__consumer_offsets` stores that group's data. The broker that leads that partition is the group coordinator.
</details>

---

### Q6: Session Timeout vs Max Poll Interval
**Difficulty**: Medium

What is the difference between `session.timeout.ms` and `max.poll.interval.ms`? Give a scenario where each one triggers a rebalance.

<details>
<summary>Hint</summary>
One detects crashes (network failures), the other detects slow processing. They are checked by different threads.
</details>

<details>
<summary>Answer</summary>

**session.timeout.ms** (default 45s): Checked by the **heartbeat thread**. If the broker doesn't receive a heartbeat within this window, the consumer is declared dead. Triggered by: network partition, JVM crash, full GC pause.

**max.poll.interval.ms** (default 5 min): Checked by the **consumer thread**. If `poll()` is not called within this window, the consumer is considered stuck/slow. Triggered by: slow record processing, blocking I/O, deadlock.

**Scenario for session.timeout.ms**: Consumer's network cable is unplugged. Heartbeats stop. After 45 seconds, the broker triggers a rebalance.

**Scenario for max.poll.interval.ms**: Consumer receives a batch of 100 records. Each record requires a slow HTTP call taking 5 seconds. Total processing: 500 seconds > 300 seconds (5 min default). Consumer is evicted from the group before it can call `poll()` again.
</details>

---

### Q7: Partition Assignment Strategies
**Difficulty**: Medium

Compare RangeAssignor and CooperativeStickyAssignor. Why is CooperativeStickyAssignor recommended for production?

<details>
<summary>Hint</summary>
Think about what happens during rebalancing and how it affects consumers that should not be affected.
</details>

<details>
<summary>Answer</summary>

**RangeAssignor**:
- Assigns contiguous ranges per topic
- Eager rebalancing: ALL partitions revoked, then ALL reassigned
- Can be uneven across topics (first consumer always gets extra partition)
- Simple but causes stop-the-world during rebalance

**CooperativeStickyAssignor**:
- Balanced distribution (like RoundRobin)
- Sticky: minimizes partition movement (like StickyAssignor)
- Cooperative: only affected partitions are revoked (no stop-the-world)
- Unaffected consumers continue processing during rebalance

**Why recommended for production**: In a large deployment with many consumers, eager rebalancing causes ALL consumers to stop simultaneously, which can cause cascading failures (timeouts, backlogs). Cooperative rebalancing only pauses the partitions that need to move, keeping the rest of the system running.
</details>

---

### Q8: Consumer Offset Reset
**Difficulty**: Easy

What does `auto.offset.reset` control? What are the three values and when does each apply?

<details>
<summary>Hint</summary>
This only matters when there is no previously committed offset for the consumer group.
</details>

<details>
<summary>Answer</summary>

`auto.offset.reset` determines behavior when a consumer starts and there is **no committed offset** for its group (first-time consumer or offsets expired).

| Value | Behavior |
|-------|----------|
| `earliest` | Start from the beginning of the partition (replay all existing data) |
| `latest` | Start from the end (only new messages produced after consumer starts) |
| `none` | Throw an exception (fail fast if no offset exists) |

This does NOT apply when a committed offset exists. If offset 500 is committed and the consumer restarts, it always resumes from 500 regardless of this setting.

Common choice: `earliest` for development/testing, `latest` for production consumers that only care about new events.
</details>

---

### Q9: Dead Letter Topic
**Difficulty**: Easy

What is a Dead Letter Topic (DLT)? Why is it important? What information does a DLT record contain?

<details>
<summary>Hint</summary>
Think of it as a "parking lot" for messages that could not be processed after all retries.
</details>

<details>
<summary>Answer</summary>

A DLT is a separate Kafka topic where records that failed processing (after exhausting retries) are sent. Naming convention: `<original-topic>.DLT`.

**Why important**:
- Prevents "poison pill" messages from blocking the consumer indefinitely
- Failed records are preserved (not lost) for later investigation
- Main consumer continues processing healthy records
- Enables monitoring/alerting on processing failures
- Records can be manually inspected and replayed after fixing the issue

**DLT record contents**:
- Original key and value (preserved as-is)
- Original headers (preserved)
- Additional error headers: exception class, exception message, stack trace, original topic, partition, offset, and timestamp
</details>

---

### Q10: Multiple Consumer Groups on One Topic
**Difficulty**: Easy

A topic has 4 partitions. Group A has 2 consumers and Group B has 1 consumer. If a producer sends 100 messages to the topic, how many messages does each group receive? How are they distributed within each group?

<details>
<summary>Hint</summary>
Each consumer group is independent. Think of it as pub-sub at the group level, queue semantics within the group.
</details>

<details>
<summary>Answer</summary>

**Group A** receives all 100 messages. They are distributed between the 2 consumers based on partition assignment (each consumer gets ~2 partitions, so roughly 50 messages each, but exact split depends on key hashing across partitions).

**Group B** also receives all 100 messages. The single consumer gets all 4 partitions and processes all 100 messages.

**Total messages processed**: 200 (100 by Group A + 100 by Group B).

This is the power of consumer groups: same data can be consumed by multiple independent services without duplication within each service.
</details>

---

## 2. Hands-On Assignments

### Assignment 1: Basic Consumer Group Observation
**Difficulty**: Easy

**Objective**: Observe how Kafka distributes partitions among consumers in the same group.

**Steps**:
1. Start the module: `mvn spring-boot:run -pl module-03-consumers`
2. Send 20 messages to the group-demo topic:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/group-demo/send?count=20"
   ```
3. Observe the logs. Which listener (listener-a1, listener-a2, listener-b1) received which messages?
4. Note the partition numbers in each log line.

**Questions to answer**:
- How many partitions did listener-a1 get? listener-a2?
- Did listener-b1 receive all 20 messages?
- Are messages from the same partition always handled by the same consumer within a group?

<details>
<summary>Hint</summary>
Group A has 2 consumers for 6 partitions, so each should get about 3. Group B has 1 consumer, so it gets all 6.
</details>

---

### Assignment 2: Manual Offset Acknowledgment
**Difficulty**: Medium

**Objective**: Understand the difference between auto-commit and manual acknowledgment.

**Steps**:
1. Send a normal message:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/manual/send?message=normal+message"
   ```
2. Observe the log: you should see "Successfully processed" and "Acknowledged".
3. Send an error-triggering message:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/manual/send?message=ERROR+bad+data"
   ```
4. Observe the log: you should see the nack and 5-second retry behavior.

**Questions to answer**:
- What happens when `ack.acknowledge()` is called?
- What happens when `ack.nack(Duration.ofSeconds(5))` is called?
- If you kill the application during the 5-second nack delay and restart, what happens to the failed message?

<details>
<summary>Hint</summary>
Since the offset was never committed for the failed message, it will be redelivered on restart.
</details>

---

### Assignment 3: Batch Consumer Throughput
**Difficulty**: Medium

**Objective**: Compare single-record vs batch consumption performance.

**Steps**:
1. Send 500 messages to the batch topic:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/batch/send?count=500"
   ```
2. Observe the BatchConsumer logs. How many records per batch?
3. Send 500 messages to the basic topic:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/basic/send?message=perf-test"
   # (repeat 500 times, or write a script)
   ```
4. Compare the log patterns.

**Questions to answer**:
- What was the average batch size in BatchConsumer?
- Why might the first batch be smaller than subsequent ones?
- What `max.poll.records` value is configured for each factory?

<details>
<summary>Hint</summary>
The batch consumer's factory has max.poll.records=500, while the default factory has 100. The first poll may return fewer records if the messages haven't all arrived yet.
</details>

---

### Assignment 4: Pause/Resume and Rebalancing
**Difficulty**: Medium

**Objective**: See how pausing a consumer affects partition assignment and message distribution.

**Steps**:
1. List all listeners:
   ```bash
   curl http://localhost:8083/api/consumers/listeners
   ```
2. Send messages to group-demo and note which consumer gets which partitions.
3. Pause listener-a1:
   ```bash
   curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/pause
   ```
4. Send more messages. Does listener-a2 now receive listener-a1's partitions?
5. Resume listener-a1:
   ```bash
   curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/resume
   ```
6. Send messages again. Are partitions rebalanced?

**Questions to answer**:
- Does pausing a consumer trigger a rebalance?
- What happens to messages on listener-a1's partitions while it is paused?
- What is the difference between pausing (heartbeat continues) and stopping (triggers rebalance)?

<details>
<summary>Hint</summary>
Pausing does NOT trigger a rebalance. Messages accumulate in the paused partitions. This is different from stopping, which removes the consumer from the group.
</details>

---

### Assignment 5: Error Handling and Dead Letter Topic
**Difficulty**: Medium

**Objective**: Observe the retry + DLT pipeline in action.

**Steps**:
1. Send an error message:
   ```bash
   curl -X POST "http://localhost:8083/api/consumers/error/send"
   ```
2. Watch the logs. Count the retry attempts.
3. After retries are exhausted, check if the record appears in the DLT:
   ```bash
   # Using kafka-console-consumer (from docker):
   docker exec -it kafka kafka-console-consumer \
     --bootstrap-server localhost:9092 \
     --topic module03-manual-topic.DLT \
     --from-beginning
   ```
4. Inspect the DLT record headers if possible (use `--property print.headers=true`).

**Questions to answer**:
- How many retry attempts occurred before the DLT?
- What interval was there between retries?
- What headers were added to the DLT record?
- What would happen if the DLT topic did not exist?

<details>
<summary>Hint</summary>
The configuration uses FixedBackOff(1000L, 3L) -- 3 retries with 1-second intervals. After 4 total attempts (1 initial + 3 retries), the record is sent to the DLT. Spring Kafka auto-creates the DLT topic if it doesn't exist (when using the TopicBuilder).
</details>

---

## 3. Challenge Problems

### Challenge 1: Implement an Exactly-Once Consumer
**Difficulty**: Hard

**Objective**: Build a consumer that achieves exactly-once processing by combining idempotent writes with manual offset management.

**Requirements**:
1. Create a new consumer that reads order events from a topic
2. Each order has a unique `orderId` field
3. Store processed orders in an in-memory `ConcurrentHashMap<String, Order>`
4. Before processing, check if the `orderId` already exists (dedup)
5. Only commit the offset after the "write" succeeds
6. Test by sending duplicate messages and verifying only one copy is stored

**Acceptance criteria**:
- No duplicates in the map, even after simulated crashes (restart the app mid-processing)
- No data loss (all unique orders are in the map)

<details>
<summary>Hint</summary>

The pattern is:
```
1. poll() records
2. For each record:
   a. Deserialize to Order
   b. Check if orderId exists in map -> if yes, skip (idempotent)
   c. Put in map
3. commitSync()
```

For true exactly-once with an external database, you would store the offset alongside the data in the same DB transaction:
```
BEGIN TRANSACTION
  INSERT INTO orders (order_id, ...) VALUES (...)
  UPDATE consumer_offsets SET offset = ? WHERE group_id = ? AND partition = ?
COMMIT
```
</details>

---

### Challenge 2: Handle the Poison Pill Problem
**Difficulty**: Hard

**Objective**: Build a robust consumer that handles "poison pill" messages (records that can never be deserialized or processed) without blocking the entire consumer.

**Requirements**:
1. Create a consumer that expects JSON-formatted `Order` objects
2. Produce some valid JSON records and some invalid ones (raw strings, malformed JSON)
3. The consumer must:
   - Successfully process valid records
   - Detect invalid records without crashing
   - Route invalid records to a DLT with error details
   - Continue processing subsequent valid records
4. Use `ErrorHandlingDeserializer` to catch deserialization failures

**Acceptance criteria**:
- Consumer never stops due to bad data
- All valid records are processed
- All invalid records end up in the DLT with appropriate error headers
- Consumer lag does not grow (offsets are committed for both valid and invalid records)

<details>
<summary>Hint</summary>

Use Spring Kafka's `ErrorHandlingDeserializer` as a wrapper:
```properties
value.deserializer=org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
spring.deserializer.value.delegate.class=org.springframework.kafka.support.serializer.JsonDeserializer
```

This catches deserialization exceptions and wraps them so the error handler (not the deserializer) can route them to the DLT.

Also configure `DefaultErrorHandler` with `addNotRetryableExceptions(DeserializationException.class)` to skip retries for bad data.
</details>

---

### Challenge 3: Design a Scalable Consumer Architecture
**Difficulty**: Hard

**Objective**: Design and implement a consumer architecture that can scale from 1 to N instances while maintaining ordering guarantees.

**Scenario**: You have an `events` topic with 12 partitions. Events have a `userId` field. All events for the same user must be processed in order, but events for different users can be processed in parallel.

**Requirements**:
1. Create a topic with 12 partitions
2. Ensure the producer uses `userId` as the key (same user -> same partition -> ordering preserved)
3. Create a consumer with configurable concurrency (1, 3, 6, 12)
4. Implement a `ConsumerRebalanceListener` that logs partition assignments
5. Add a REST endpoint to dynamically change concurrency
6. Add metrics: messages processed per second, consumer lag per partition

**Acceptance criteria**:
- Events for the same userId are always processed in order
- Increasing concurrency increases throughput (up to 12)
- Decreasing concurrency triggers graceful rebalancing
- Partition assignment changes are logged
- No data loss during scaling events

<details>
<summary>Hint</summary>

Key design decisions:
1. Use `userId` as the Kafka record key -> Kafka's default partitioner ensures same key -> same partition
2. Within a partition, records are ordered -> single-threaded consumer per partition preserves order
3. Set concurrency = number of desired parallel consumers (max 12)
4. Use `CooperativeStickyAssignor` for smooth scaling
5. In `onPartitionsRevoked`, commit offsets and flush any in-progress work
6. For metrics, use Micrometer + Spring Kafka's built-in metrics (consumer lag, records consumed, etc.)

To dynamically change concurrency:
```java
ConcurrentMessageListenerContainer container =
    (ConcurrentMessageListenerContainer) registry.getListenerContainer("my-listener");
container.stop();
container.setConcurrency(newConcurrency);
container.start();
```
Note: this triggers a rebalance.
</details>
