# Module 12 - Share Consumers (KIP-932): Questions & Assignments

---

## Part 1: Conceptual Questions (10 Questions)

### Question 1: Share Groups vs Consumer Groups (Difficulty: Easy)

**Question:** Explain the fundamental difference between a traditional Kafka consumer group and a share group. Why can a consumer group have at most N active consumers (where N is the number of partitions), while a share group has no such limit?

<details>
<summary>Hint</summary>
Think about the partition assignment model. In a consumer group, each partition is assigned to exactly one consumer. What happens in a share group?
</details>

<details>
<summary>Answer</summary>

In a **traditional consumer group**, each partition is assigned to exactly one consumer. This 1:1 (or N:1) mapping means that if there are 6 partitions, at most 6 consumers can be active -- additional consumers have no partitions to read from and sit idle.

In a **share group**, there is no partition assignment at all. All consumers can read from all partitions. The broker distributes individual **records** (not partitions) among consumers. When a consumer calls `poll()`, the broker returns the next batch of available records from any partition, regardless of how many other consumers are also reading from those partitions.

This means:
- **Consumer group**: Parallelism is bounded by partition count
- **Share group**: Parallelism is bounded by record count (effectively unlimited consumers)
</details>

---

### Question 2: Record State Machine (Difficulty: Medium)

**Question:** Draw and explain the state machine for a record in a share group. What are the four possible states, and what transitions are possible between them? For each transition, explain what triggers it.

<details>
<summary>Hint</summary>
The four states are: Available, Acquired, Acknowledged, and Archived. Think about what happens when a consumer polls, acknowledges (ACCEPT), releases (RELEASE), or rejects (REJECT) a record. Also consider what happens on lock timeout.
</details>

<details>
<summary>Answer</summary>

**States:**
1. **Available** -- Record is ready to be delivered to any consumer
2. **Acquired** -- Record is locked to a specific consumer (delivered via `poll()`)
3. **Acknowledged** -- Record has been successfully processed (terminal state)
4. **Archived** -- Record has been rejected or exceeded max delivery count (terminal state)

**Transitions:**
- `Available → Acquired`: Consumer calls `poll()`, broker delivers the record and starts an acquisition lock
- `Acquired → Acknowledged`: Consumer calls `acknowledge(record, ACCEPT)` or implicit ack on next `poll()`
- `Acquired → Available`: Consumer calls `acknowledge(record, RELEASE)`, or the acquisition lock times out, or the consumer crashes
- `Acquired → Archived`: Consumer calls `acknowledge(record, REJECT)`
- `Available → Archived`: Record's delivery count exceeds `share.group.max.delivery.count` (after cycling through Available → Acquired → Available multiple times)

Terminal states (Acknowledged and Archived) have no outgoing transitions.
</details>

---

### Question 3: Acquisition Lock (Difficulty: Medium)

**Question:** What is an acquisition lock in the context of share groups? What happens if a consumer takes longer to process a record than the lock duration? What problems can this cause, and how would you mitigate them?

<details>
<summary>Hint</summary>
Think about what "at-least-once" means. If the lock expires, the record becomes Available again. What if the original consumer is still processing it?
</details>

<details>
<summary>Answer</summary>

An **acquisition lock** is a time-bound lock placed on a record when it is delivered to a consumer via `poll()`. While the lock is held:
- The record is in Acquired state
- No other consumer in the share group can receive this record
- The lock has a timeout (`share.record.lock.duration.ms`, default 30 seconds)

**If processing takes longer than the lock duration:**
1. The lock expires
2. The broker transitions the record back to Available
3. Another consumer picks up the record via `poll()`
4. Now two consumers are processing the same record simultaneously
5. The first consumer eventually finishes and calls `acknowledge()`, but the record may already be acknowledged by the second consumer

**Problems:** Duplicate processing. The same record is processed twice (or more).

**Mitigations:**
1. **Increase lock duration**: Set `share.record.lock.duration.ms` to be longer than your worst-case processing time
2. **Idempotent processing**: Design your processing to be safe when executed multiple times (use unique task IDs for deduplication)
3. **Faster processing**: Break large tasks into smaller subtasks
4. **External deduplication**: Use a database unique constraint or Redis SET NX to prevent duplicate execution
</details>

---

### Question 4: `__share_group_state` Topic (Difficulty: Hard)

**Question:** Explain the role of the `__share_group_state` internal topic. How does it differ from `__consumer_offsets`? Why does per-record state tracking require a different storage mechanism than per-partition offset tracking?

<details>
<summary>Hint</summary>
`__consumer_offsets` stores one offset number per (group, topic, partition) tuple. Share groups need to track the state of potentially thousands of individual records. What are the implications for storage volume and write frequency?
</details>

<details>
<summary>Answer</summary>

**`__consumer_offsets`** stores a single committed offset per (group, topic, partition) combination. This is very compact: for a group consuming 100 partitions, there are only 100 entries. Writes happen only when offsets are committed (periodic or manual).

**`__share_group_state`** stores per-record state for all in-flight records in all share groups. This includes:
- Record state (Available, Acquired, Acknowledged, Archived)
- Which consumer holds the acquisition lock
- Lock expiration time
- Delivery count
- Share-Partition Start Offset (SPSO)

The difference arises because:
1. **Volume**: Instead of 1 entry per partition, there can be thousands of entries (one per in-flight record per partition)
2. **Write frequency**: State changes on every `poll()` (Acquired) and every `acknowledge()` (Acknowledged/Released/Archived), which is much more frequent than offset commits
3. **Granularity**: Consumer offsets are monotonically increasing -- committing offset 150 implicitly covers all records <= 150. Share group state is per-record and non-monotonic (record 150 might be Acknowledged while 148 is still Acquired)
4. **Compaction**: Both topics use log compaction, but `__share_group_state` has more entries to compact

The broker maintains this state in-memory for performance and periodically persists snapshots to `__share_group_state` for durability. On broker restart, the state is rebuilt from this topic.
</details>

---

### Question 5: No Ordering Guarantee (Difficulty: Medium)

**Question:** Why do share groups not provide ordering guarantees within a partition? Give a concrete example of a use case where this would cause problems, and one where it does not matter.

<details>
<summary>Hint</summary>
Think about what happens when records from the same partition are distributed to different consumers. Consumer A gets record 100, Consumer B gets record 101. If B finishes first...
</details>

<details>
<summary>Answer</summary>

Share groups distribute records from the same partition to different consumers. Each consumer processes independently at different speeds. This means:
- Record at offset 100 goes to Consumer A
- Record at offset 101 goes to Consumer B
- Consumer B finishes first, so record 101 is processed before record 100
- If Consumer A releases record 100 (failure), it might be redelivered to Consumer C, further changing the order

**Problematic use case: Bank account transactions**
If records represent "deposit $100" (offset 100) and "withdraw $150" (offset 101) for the same account, processing them out of order (withdrawal first) would incorrectly show an overdraft.

**Fine use case: Sending notification emails**
If records represent "send welcome email to user A" (offset 100) and "send order confirmation to user B" (offset 101), the order does not matter because these are independent operations targeting different users.

**General rule:** Share groups are safe when records are **independent** of each other. They are unsafe when records have **causal dependencies** (especially for the same entity/key).
</details>

---

### Question 6: Exactly-Once Semantics (Difficulty: Hard)

**Question:** Why do share groups only support at-least-once delivery semantics, not exactly-once? Explain how the acquisition lock mechanism makes exactly-once impractical.

<details>
<summary>Hint</summary>
Kafka's exactly-once for consumer groups uses transactions (read-process-write in a single transaction). Think about what happens with per-record acknowledgments and lock timeouts in share groups.
</details>

<details>
<summary>Answer</summary>

Kafka's exactly-once semantics for consumer groups work through **transactions**: the consumer reads records, processes them, produces output, and commits offsets -- all atomically in a single transaction. The key insight is that offset commits are part of the transaction: if the transaction fails, the offset is not committed, and the record is reprocessed.

Share groups break this model because:

1. **No offset commits**: Share groups use per-record acknowledgments instead of offset commits. There is no way to atomically tie an acknowledgment to a transactional produce.

2. **Lock timeout creates inherent duplicates**: If a consumer's processing takes longer than the lock duration, the record is returned to Available and redelivered to another consumer. This is a **broker-side decision** that the consumer cannot prevent or roll back. Even with transactions, the broker has already given the record to someone else.

3. **Acknowledgment is not idempotent in the transactional sense**: When you acknowledge a record with ACCEPT, the broker updates its state. If your transaction later fails and you want to "un-acknowledge," there is no mechanism for that.

4. **Multiple consumers**: With multiple consumers potentially processing the same record (due to lock timeout), coordinating exactly-once across them would require a distributed consensus protocol, which is impractical.

Therefore, share group consumers MUST implement idempotent processing to handle the inherent at-least-once delivery.
</details>

---

### Question 7: Share Groups vs RabbitMQ (Difficulty: Medium)

**Question:** A team currently uses RabbitMQ for work distribution with Kafka for event streaming. They are considering replacing RabbitMQ with Kafka share groups. What are the advantages and disadvantages of this consolidation?

<details>
<summary>Hint</summary>
Think about operational complexity, durability, feature differences (message TTL, priority queues, routing), and the learning curve.
</details>

<details>
<summary>Answer</summary>

**Advantages of consolidation (replacing RabbitMQ with share groups):**
1. **Single system to operate**: One cluster to monitor, upgrade, secure, and troubleshoot
2. **No bridge/sync**: Eliminate the consumer that reads from Kafka and produces to RabbitMQ
3. **Kafka's durability**: Messages are stored in the commit log with configurable retention, not ephemeral like RabbitMQ
4. **Kafka's throughput**: Kafka generally handles higher throughput than RabbitMQ
5. **Unified monitoring**: Single set of metrics, dashboards, and alerts
6. **Kafka ecosystem**: Schema Registry, Connect, and other tools work with both streaming and queue use cases

**Disadvantages:**
1. **Feature gap**: RabbitMQ has features that Kafka share groups lack:
   - **Priority queues**: RabbitMQ supports message priorities natively
   - **Message TTL**: RabbitMQ can expire individual messages; Kafka uses time-based retention for entire topics
   - **Dead letter exchanges**: RabbitMQ has sophisticated routing of failed messages
   - **Delayed messages**: RabbitMQ supports delayed delivery
   - **Complex routing**: RabbitMQ's exchange/binding model is more flexible than Kafka's topic-based routing
2. **Maturity**: Share groups are new (Kafka 4.0); RabbitMQ's queue model has been battle-tested for 15+ years
3. **Ecosystem support**: Not all Kafka client libraries, frameworks, and tools support share groups yet
4. **No exactly-once**: RabbitMQ can provide exactly-once with publisher confirms + consumer acks; share groups are at-least-once only
5. **Higher broker overhead**: Per-record state tracking adds overhead compared to RabbitMQ's simpler queue model
</details>

---

### Question 8: Delivery Count (Difficulty: Easy)

**Question:** What is the delivery count in share groups, and what happens when it exceeds the maximum? How would you handle records that are archived due to exceeding the max delivery count?

<details>
<summary>Hint</summary>
Each time a record transitions from Available to Acquired, the count increments. Think about what "archived" means and how you'd avoid losing these records.
</details>

<details>
<summary>Answer</summary>

The **delivery count** tracks how many times a record has been delivered to any consumer (i.e., how many times it transitioned from Available to Acquired). Each `poll()` that includes this record increments the count.

When the delivery count exceeds `share.group.max.delivery.count` (default 5), the record is automatically moved to the **Archived** state by the broker. The record will never be delivered again to any consumer in the share group.

**Handling archived records:**

Since the broker archives records silently (from the application's perspective), you should:

1. **Log every RELEASE**: When you release a record, log its details and current delivery count so you have a trail
2. **Monitor the archived rate**: Set up alerts on the `records-archived-rate` broker metric
3. **Implement a Dead Letter Topic (DLT)**: Before releasing a record, check if the delivery count is approaching the max. If so, produce the record to a DLT topic and then ACCEPT it (to avoid the broker archiving it without your knowledge)
4. **Examine archived records**: Use the broker logs and `__share_group_state` topic to investigate what records were archived and why
</details>

---

### Question 9: Scaling Share Groups (Difficulty: Medium)

**Question:** Describe what happens when a new consumer joins an existing share group with 5 active consumers. Compare this with what happens when a new consumer joins a traditional consumer group with 5 consumers and 6 partitions.

<details>
<summary>Hint</summary>
Traditional consumer groups trigger a rebalance. What do share groups do?
</details>

<details>
<summary>Answer</summary>

**Traditional consumer group (6 partitions, 5 consumers → 6th joins):**
1. New consumer sends JoinGroup request
2. **Rebalance is triggered** -- ALL consumers pause processing
3. All consumers revoke their current partition assignments
4. The group leader recalculates partition assignments (e.g., 1 partition per consumer)
5. New assignments are distributed to all consumers
6. All consumers resume processing with new assignments
7. **Impact**: All 5 existing consumers are disrupted. Processing stops during the rebalance (seconds to minutes). With CooperativeStickyAssignor, the disruption is reduced but not eliminated.

**Share group (6th consumer joins):**
1. New consumer sends a heartbeat / joins the share group
2. The coordinator registers the new member
3. **No rebalance occurs** -- existing consumers continue processing without any disruption
4. The new consumer calls `poll()` and immediately starts receiving records from the broker
5. The broker now distributes records among 6 consumers instead of 5
6. **Impact**: Zero disruption. Existing consumers are not affected at all. The new consumer seamlessly starts receiving work.

This is one of the most significant operational advantages of share groups: **elastic scaling without coordination overhead**.
</details>

---

### Question 10: Implicit vs Explicit Acknowledgment (Difficulty: Medium)

**Question:** Explain the difference between implicit and explicit acknowledgment in `KafkaShareConsumer`. When would you use each? What happens if you mix them incorrectly?

<details>
<summary>Hint</summary>
Implicit acknowledgment happens when you call `poll()` without having explicitly acknowledged records from the previous poll. Think about what this means for error handling.
</details>

<details>
<summary>Answer</summary>

**Implicit acknowledgment:** When you call `poll()` again without explicitly acknowledging records from the previous `poll()`, all unacknowledged records are automatically acknowledged with **ACCEPT**. This is the "happy path" -- process records, call `poll()`, and records are considered done.

```java
// Implicit ack: all records from previous poll() are ACCEPTed when you call poll() again
while (running) {
    ConsumerRecords<K, V> records = shareConsumer.poll(timeout);
    for (ConsumerRecord<K, V> record : records) {
        process(record); // If this succeeds, no explicit ack needed
    }
    // Next poll() implicitly ACCEPTs all records from above
}
```

**Explicit acknowledgment:** You call `acknowledge(record, type)` for specific records. This is required when you need to RELEASE or REJECT specific records.

```java
// Explicit ack: fine-grained control per record
for (ConsumerRecord<K, V> record : records) {
    try {
        process(record);
        shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);
    } catch (TemporaryException e) {
        shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);
    }
}
```

**When to use each:**
- **Implicit**: When all records are expected to succeed (simple, less code)
- **Explicit**: When you need per-record failure handling (RELEASE for retry, REJECT for poison pills)

**Mixing incorrectly:** If you explicitly acknowledge some records but not others, the unacknowledged records will be implicitly ACCEPTed on the next `poll()`. This can hide failures:

```java
for (ConsumerRecord<K, V> record : records) {
    try {
        process(record);
        // Forgot to explicitly ack "record C" that failed
    } catch (Exception e) {
        log.error("Failed", e);
        // BUG: no acknowledge(record, RELEASE) here!
    }
}
// Next poll() implicitly ACCEPTs ALL records, including the failed one
// The failed record is lost -- it will not be retried!
```

**Best practice:** If you need to handle failures, always explicitly acknowledge EVERY record (ACCEPT for success, RELEASE for retry, REJECT for permanent failure). Don't rely on implicit ack when error handling is important.
</details>

---

## Part 2: Hands-On Assignments (5 Assignments)

### Assignment 1: Basic Share Consumer (Difficulty: Easy)

**Objective:** Set up a working share consumer that processes messages from a topic.

**Steps:**
1. Start Kafka 4.0 using the provided Docker Compose file
2. Create a topic `assignment1-tasks` with 3 partitions
3. Write a `KafkaShareConsumer` that:
   - Joins share group `assignment1-workers`
   - Subscribes to `assignment1-tasks`
   - Polls for records and logs each record's partition, offset, key, and value
   - Explicitly acknowledges each record with ACCEPT
4. Run 3 instances of your consumer (3 threads or 3 processes)
5. Produce 30 messages to the topic using the console producer
6. **Verify**: All 30 messages are processed, with messages distributed across all 3 consumers (not all going to one consumer)

**Deliverable:** A Java program and log output showing the distribution of messages across consumers.

---

### Assignment 2: Failure Handling and Redelivery (Difficulty: Medium)

**Objective:** Implement a share consumer that handles failures using RELEASE and REJECT.

**Steps:**
1. Create a topic `assignment2-tasks` with 2 partitions
2. Write a share consumer that:
   - Parses each message as JSON into a Task object
   - If `taskType` is `"FAIL_TEMPORARY"`, acknowledge with RELEASE (simulating a temporary failure)
   - If `taskType` is `"FAIL_PERMANENT"`, acknowledge with REJECT
   - If `taskType` is `"SUCCESS"`, process and acknowledge with ACCEPT
   - Log the delivery count (available in record headers) for each record
3. Produce messages with different task types
4. **Verify**:
   - `SUCCESS` tasks are processed once
   - `FAIL_TEMPORARY` tasks are redelivered to other consumers (up to max delivery count)
   - `FAIL_PERMANENT` tasks are rejected and archived immediately
   - After max delivery count, `FAIL_TEMPORARY` tasks are archived by the broker

**Deliverable:** Code and log output showing redelivery behavior and max delivery count enforcement.

---

### Assignment 3: Performance Comparison (Difficulty: Medium)

**Objective:** Compare throughput and latency of consumer groups vs share groups for the same workload.

**Steps:**
1. Create two topics: `assignment3-cg` (6 partitions) and `assignment3-sg` (3 partitions)
2. Produce 10,000 messages to each topic (identical messages)
3. **Consumer Group test**: Run 6 consumers in a consumer group on `assignment3-cg`. Measure:
   - Total time to process all 10,000 messages
   - Messages per second per consumer
   - Distribution of messages across consumers
4. **Share Group test**: Run 6 consumers in a share group on `assignment3-sg`. Measure the same metrics.
5. Repeat with 12 consumers for each approach. Note what happens:
   - Consumer group: 6 consumers idle (only 6 partitions)
   - Share group: All 12 consumers active

**Deliverable:** A comparison table with throughput, latency, and distribution metrics for both approaches at 6 and 12 consumers.

---

### Assignment 4: Lock Timeout Investigation (Difficulty: Hard)

**Objective:** Observe and understand the acquisition lock timeout behavior.

**Steps:**
1. Create a topic `assignment4-tasks` with 1 partition
2. Configure the broker with `share.record.lock.duration.ms=10000` (10 seconds)
3. Write a share consumer that:
   - Receives a record
   - Sleeps for 15 seconds (simulating slow processing, longer than the lock)
   - Then acknowledges the record
4. Run 2 consumer instances
5. Produce 5 messages
6. **Observe**:
   - Consumer A picks up message 1, starts sleeping
   - After 10 seconds, lock expires, message 1 returns to Available
   - Consumer B picks up message 1 (redelivered!)
   - Consumer B processes it faster (also sleeps 15s, but still...)
   - Consumer A wakes up and tries to acknowledge -- what happens?
7. **Questions to answer**:
   - How many times was each message processed?
   - What happens when a consumer acknowledges an already-acknowledged record?
   - What is the delivery count for each message?

**Deliverable:** Log output showing duplicate processing and answers to the above questions.

---

### Assignment 5: Share Consumer with Spring Boot Integration (Difficulty: Hard)

**Objective:** Build a complete Spring Boot application that uses share consumers for task distribution.

**Steps:**
1. Use the provided module-12 project structure
2. Implement:
   - REST endpoint to submit tasks (POST with task JSON body)
   - REST endpoint to submit a batch of tasks (POST with list of tasks)
   - REST endpoint to view processing status (GET returns counts of processed, failed, pending)
   - Task producer that sends tasks to Kafka with the task ID as the key
   - 3 share consumer threads that process tasks
   - In-memory tracking of task status (ConcurrentHashMap)
3. Simulate task processing:
   - `IMAGE_RESIZE`: Takes 2 seconds, always succeeds
   - `EMAIL_SEND`: Takes 1 second, fails 20% of the time (RELEASE for retry)
   - `PDF_GENERATE`: Takes 3 seconds, fails if payload is empty (REJECT)
   - `UNKNOWN`: Always fails permanently (REJECT)
4. **Test scenario**: Submit 50 tasks of mixed types and verify:
   - All `IMAGE_RESIZE` tasks complete successfully
   - `EMAIL_SEND` tasks eventually succeed after retries
   - `PDF_GENERATE` with empty payload is rejected
   - `UNKNOWN` tasks are rejected
   - The status endpoint reflects the correct counts

**Deliverable:** Complete Spring Boot application with REST API and log output showing task distribution and failure handling.

---

## Part 3: Design & Challenge Problems (5 Problems)

### Problem 1: Design a Distributed Task Queue (Difficulty: Hard)

**Scenario:** You are designing a distributed task queue for an e-commerce platform. The system needs to:
- Process 10,000 tasks per minute at peak
- Support 5 task types: order processing, inventory update, email notification, payment processing, shipping label generation
- Each task type has different processing times (100ms to 5s)
- Tasks must be retried up to 3 times on failure
- Failed tasks must be logged and monitored
- The system must scale horizontally during peak hours

**Design Questions:**
1. Would you use one Kafka topic for all task types, or separate topics? Why?
2. Would you use one share group or multiple share groups? Why?
3. How would you set the `share.record.lock.duration.ms` given the different processing times (100ms to 5s)?
4. How would you implement the dead-letter handling for tasks that exceed max delivery count?
5. How would you implement priority processing (e.g., payment tasks before email tasks)?
6. Draw the architecture diagram.

<details>
<summary>Hint</summary>
Consider that share groups have no ordering guarantees. For priority, think about separate topics. For lock duration, think about the worst case. For dead letters, remember that the broker archives silently.
</details>

---

### Problem 2: Handle Poison Pills in Share Groups (Difficulty: Hard)

**Scenario:** Your share consumer processes JSON messages. Occasionally, a malformed JSON message is produced to the topic. This "poison pill" message causes a parsing exception on every delivery attempt.

**Challenge:**
1. Without any special handling, what happens to the poison pill? (Think about delivery count and archival)
2. Design a robust poison pill handling strategy that:
   - Detects poison pills as early as possible (first attempt)
   - Sends the poison pill to a dead-letter topic with the error details
   - Does NOT waste delivery attempts on known-bad messages
   - Allows the rest of the share group to continue processing normally
3. How would you implement a "poison pill monitor" that alerts when poison pills are detected?
4. How would you replay/reprocess records from the dead-letter topic after fixing the issue?

<details>
<summary>Hint</summary>
Separate your processing into two phases: (1) deserialization/validation and (2) business logic. Phase 1 failures are permanent (REJECT). Phase 2 failures might be temporary (RELEASE) or permanent (REJECT) depending on the exception type.
</details>

---

### Problem 3: Migrating from RabbitMQ to Share Groups (Difficulty: Hard)

**Scenario:** Your company currently uses the following architecture:
- Kafka for event streaming (order events, inventory events)
- A bridge consumer reads from Kafka and produces to RabbitMQ
- RabbitMQ for task distribution to worker pools
- 3 RabbitMQ queues: `order-tasks`, `inventory-tasks`, `notification-tasks`
- Each queue has 10 worker consumers

**Challenge:**
1. Design the migration plan from RabbitMQ to Kafka share groups
2. Address:
   - How to run both systems in parallel during migration (shadow mode)
   - How to verify that the share group approach processes the same tasks correctly
   - How to handle the cutover (switch from RabbitMQ to share groups)
   - How to roll back if share groups have issues
3. What RabbitMQ features will you lose, and how will you work around them?
   - Message TTL
   - Priority queues
   - Dead letter exchanges with routing
4. What operational changes are needed?
   - Monitoring dashboards
   - Alert thresholds
   - Runbook updates

<details>
<summary>Hint</summary>
For parallel running, produce to both RabbitMQ and the Kafka topic, but only process from one. Use feature flags to switch. For TTL, consider application-level TTL checks in the share consumer.
</details>

---

### Problem 4: Share Group Autoscaler (Difficulty: Expert)

**Scenario:** You want to build an autoscaler for your share group consumers running in Kubernetes.

**Challenge:**
1. Design metrics-based autoscaling for share group consumers:
   - What metrics would you use to decide when to scale up? (e.g., consumer lag, processing rate, lock timeout rate)
   - What metrics would you use to decide when to scale down?
   - How would you avoid "flapping" (rapid scale up/down cycles)?
2. How does scaling share group consumers differ from scaling traditional consumer group consumers?
   - With consumer groups, you must also scale partitions. Do share groups have this constraint?
   - How does the absence of rebalancing affect scaling speed?
3. Design the Kubernetes HPA (Horizontal Pod Autoscaler) configuration:
   - Which custom metrics would you expose?
   - What would the scaling thresholds be?
   - What is the cooldown period?
4. Implement a simple autoscaling controller (pseudocode) that monitors share group metrics and adjusts the replica count.

<details>
<summary>Hint</summary>
The key advantage of share groups for autoscaling is that adding/removing consumers has zero disruption. Focus on the rate of available records (backlog) and the acknowledgment rate (throughput). Scale up when backlog grows faster than throughput.
</details>

---

### Problem 5: Exactly-Once Task Processing with Share Groups (Difficulty: Expert)

**Scenario:** Your share group consumer processes payment tasks. Each task debits a customer's account. Processing a task twice would charge the customer twice. Share groups only provide at-least-once delivery.

**Challenge:**
1. Design an idempotency mechanism that guarantees each task is executed exactly once, even though the share group may deliver it multiple times:
   - Use the task ID as an idempotency key
   - How would you store processed task IDs? (Database, Redis, in-memory)
   - How long do you need to retain processed task IDs?
   - What happens if the idempotency store is unavailable?
2. Implement the idempotency check:
   - Pseudocode for the check-and-process flow
   - How to handle race conditions (two consumers process the same task simultaneously due to lock timeout)
   - How to handle the case where the idempotency store write succeeds but the business logic fails
3. Design an idempotent payment processing pipeline:
   - Task arrives from share group
   - Check idempotency store
   - Start database transaction
   - Debit customer account
   - Record task ID in idempotency store (same transaction)
   - Commit transaction
   - Acknowledge record (ACCEPT)
4. What happens if the process crashes between committing the transaction and acknowledging the record?

<details>
<summary>Hint</summary>
The key insight is to make the idempotency check and the business logic part of the SAME database transaction. If the transaction commits, the task is done (even if ack fails, redelivery will see it in the idempotency store). If the transaction rolls back, the task can be safely retried.
</details>

---

## Scoring Guide

| Difficulty | Points | Time Estimate |
|-----------|--------|---------------|
| Easy | 10 points | 15-30 minutes |
| Medium | 20 points | 30-60 minutes |
| Hard | 30 points | 1-3 hours |
| Expert | 50 points | 3-8 hours |

| Section | Total Points |
|---------|-------------|
| Conceptual Questions (10) | 200 points |
| Hands-On Assignments (5) | 130 points |
| Design Problems (5) | 190 points |
| **Grand Total** | **520 points** |

---

## Self-Assessment Rubric

- **0-150 points**: Beginner -- Review the EXPLANATION.md and focus on understanding the fundamentals
- **150-300 points**: Intermediate -- You understand the concepts; focus on hands-on practice
- **300-420 points**: Advanced -- You can build production share consumer systems
- **420-520 points**: Expert -- You deeply understand the internals and can design complex systems
