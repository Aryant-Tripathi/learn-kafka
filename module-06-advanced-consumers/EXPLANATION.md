# Module 06 - Advanced Consumer Patterns

## Table of Contents
1. [Seek Operations](#seek-operations)
2. [Manual Partition Assignment](#manual-partition-assignment)
3. [Exactly-Once Consumption Patterns](#exactly-once-consumption-patterns)
4. [Consumer Interceptors](#consumer-interceptors)
5. [Handling Poison Pills / Deserialization Errors](#handling-poison-pills--deserialization-errors)
6. [Dead Letter Topics (DLT)](#dead-letter-topics-dlt)
7. [Retry Patterns](#retry-patterns)
8. [Pause/Resume for Backpressure](#pauseresume-for-backpressure)
9. [Consumer Thread Safety](#consumer-thread-safety)
10. [Consumer Metrics and Monitoring](#consumer-metrics-and-monitoring)

---

## Seek Operations

### What Is Seeking?

The `seek()` API allows a consumer to move its position within a partition to an arbitrary offset. This bypasses the normal sequential consumption model and is useful for:
- **Replaying data**: Reprocess all messages from the beginning
- **Skipping ahead**: Jump past known-bad data
- **Time-based queries**: Find and consume from a specific point in time
- **Disaster recovery**: Reset to a known-good offset after a processing bug

### Types of Seek Operations

```mermaid
flowchart LR
    subgraph "Partition 0 (offsets 0-99)"
        direction LR
        O0["0"] --- O1["1"] --- O2["..."] --- O25["25"] --- O26["..."] --- O50["50"] --- O51["..."] --- O99["99"]
    end

    S1["seekToBeginning()"] -.->|"Position → 0"| O0
    S2["seek(50)"] -.->|"Position → 50"| O50
    S3["seekToEnd()"] -.->|"Position → 100 (next)"| O99
    S4["offsetsForTimes(ts)"] -.->|"Position → offset at timestamp"| O25

    style S1 fill:#9f9
    style S2 fill:#ff9
    style S3 fill:#f99
    style S4 fill:#99f
```

### Seek Operations Detail

| Method | Behavior | Use Case |
|---|---|---|
| `seekToBeginning(partitions)` | Move to offset 0 (or earliest available) | Full replay, reprocessing |
| `seekToEnd(partitions)` | Move to the high-water mark (next offset to be written) | Skip all existing data, consume only new |
| `seek(partition, offset)` | Move to an exact offset | Resume from a checkpoint, skip known-bad range |
| `offsetsForTimes(timestamps)` | Find the earliest offset with timestamp >= given value, then seek | Time-based replay (e.g., "replay last 2 hours") |

### Seek by Timestamp: How It Works

Kafka stores a time index for each log segment that maps timestamps to offsets. The `offsetsForTimes()` call:
1. Sends a `ListOffsetsRequest` to each partition leader
2. The broker binary-searches the time index to find the first offset >= the target timestamp
3. Returns a map of `TopicPartition -> OffsetAndTimestamp`
4. You then call `seek()` with the returned offset

**Important**: Timestamps are only reliable if `message.timestamp.type=CreateTime` (the default). With `LogAppendTime`, the broker overwrites the producer timestamp with the append time.

### ConsumerSeekAware in Spring Kafka

Spring Kafka provides the `ConsumerSeekAware` interface for seek operations within `@KafkaListener` methods:

```java
public interface ConsumerSeekAware {
    void registerSeekCallback(ConsumerSeekCallback callback);
    void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                              ConsumerSeekCallback callback);
    void onPartitionsRevoked(Collection<TopicPartition> partitions);
}
```

The `ConsumerSeekCallback` provides:
- `seek(topic, partition, offset)`
- `seekToBeginning(topic, partition)`
- `seekToEnd(topic, partition)`
- `seekRelative(topic, partition, offset, toCurrent)` -- seek relative to current/beginning/end
- `seekToTimestamp(topic, partition, timestamp)`

---

## Manual Partition Assignment

### subscribe() vs assign()

Kafka consumers have two partition assignment strategies:

| Feature | `subscribe()` | `assign()` |
|---|---|---|
| Partition assignment | Automatic (by group coordinator) | Manual (by application) |
| Consumer group | Required | Optional (works with or without) |
| Rebalancing | Yes (on join/leave) | No |
| Topic pattern matching | Yes (`subscribe(Pattern)`) | No |
| Offset commit | Automatic or manual | Manual only (no group coordination) |
| Use case | Standard consumption | Special: replay, standby, ETL |

### When to Use Manual Assignment

1. **Standby consumers**: Read all partitions of a topic for local caching, without joining a group
2. **Batch ETL jobs**: Process specific partitions independently
3. **Parallel consumers without rebalancing**: Each instance knows its partition assignment statically
4. **Replay tools**: Consume from specific offsets without affecting the consumer group

### Manual Assignment Flow

```mermaid
sequenceDiagram
    participant App as Application
    participant C as KafkaConsumer
    participant B as Broker

    Note over App: No group coordinator involved!

    App->>C: assign([TopicPartition("orders", 0),<br/>TopicPartition("orders", 1)])
    C->>C: Set local assignment (no group join)

    App->>C: seek(TopicPartition("orders", 0), 100)
    App->>C: seek(TopicPartition("orders", 1), 200)

    loop Poll loop
        App->>C: poll(Duration.ofMillis(1000))
        C->>B: FetchRequest for partitions 0 and 1
        B->>C: FetchResponse with records
        C->>App: ConsumerRecords
        App->>App: Process records
    end

    Note over App: No rebalancing will ever occur
```

### Key Difference: No Rebalancing

With `assign()`, the consumer never joins a consumer group, so:
- No rebalancing on instance start/stop
- No partition revocation callbacks
- You are responsible for covering all partitions
- If an instance dies, its partitions are NOT reassigned automatically

---

## Exactly-Once Consumption Patterns

### The Challenge

Even with idempotent/transactional producers, the consumer side can introduce duplicates:
1. Consumer reads message, processes it, but crashes before committing offset
2. On restart, the consumer re-reads the same message and processes it again

### Solutions

**Pattern 1: Transactional consume-transform-produce (Kafka-to-Kafka)**
- Use `sendOffsetsToTransaction()` to atomically commit offsets with output messages
- Covered in Module 05 (EOS)

**Pattern 2: Idempotent processing (Kafka-to-External)**
- Make the processing operation idempotent using natural keys or dedup tables
- Example: Use a database UPSERT with the Kafka offset as a unique constraint

**Pattern 3: Consumer-side deduplication**
- Track processed offsets in an external store (Redis, database)
- On each record, check if it has been processed before
- Works but adds latency and complexity

---

## Consumer Interceptors

### What Are Consumer Interceptors?

Interceptors are hooks that execute before/after message consumption:

- `onConsume(ConsumerRecords)`: Called after `poll()` but before records are returned to the application. Can modify or filter records.
- `onCommit(Map<TopicPartition, OffsetAndMetadata>)`: Called after offset commit.

### Use Cases

1. **Metrics collection**: Count messages, track lag
2. **Logging**: Log every consumed message for audit
3. **Filtering**: Remove records based on headers or content
4. **Deserialization decoration**: Add metadata before processing
5. **Schema validation**: Reject invalid records early

### Configuration

```properties
# Add to consumer properties
interceptor.classes=com.example.MyConsumerInterceptor
```

Spring Kafka also provides `RecordInterceptor<K, V>` which integrates more naturally with Spring's listener infrastructure.

---

## Handling Poison Pills / Deserialization Errors

### The Poison Pill Problem

A "poison pill" is a message that cannot be deserialized. Without handling, it causes an infinite loop:

```
poll() → deserialize fails → exception → poll() → same message → deserialize fails → ...
```

The consumer is stuck because it cannot advance past the bad message.

### Solutions

**Solution 1: ErrorHandlingDeserializer (Spring Kafka)**

Wraps the actual deserializer and catches exceptions, returning a null value or a special error object instead of throwing:

```properties
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
spring.kafka.consumer.properties.spring.deserializer.value.delegate.class=org.apache.kafka.common.serialization.StringDeserializer
```

**Solution 2: LogAndContinueErrorHandler**

Logs the error and skips the record:

```java
@Bean
public CommonErrorHandler errorHandler() {
    return new CommonLoggingErrorHandler();
}
```

**Solution 3: Dead Letter Topic**

Route the unprocessable message to a DLT for later investigation (see next section).

---

## Dead Letter Topics (DLT)

### What Is a Dead Letter Topic?

A DLT is a separate Kafka topic where messages that cannot be processed are routed. This prevents poison pills from blocking consumption while preserving the failed messages for later analysis or reprocessing.

### DLT Pattern

```mermaid
flowchart TB
    subgraph "Normal Flow"
        IT[Input Topic] -->|"poll()"| C[Consumer]
        C -->|"Process"| P[Processing Logic]
        P -->|"Success"| OC[Commit Offset]
    end

    subgraph "Error Flow"
        P -->|"Failure after retries"| DLT[Dead Letter Topic]
        DLT -->|"Later analysis"| ADMIN[Admin / Monitoring]
        DLT -->|"Reprocessing"| REPLAY[Replay Tool]
    end

    style DLT fill:#f99
    style OC fill:#9f9
```

### DLT Naming Convention

Spring Kafka uses the convention: `<original-topic>.DLT`

For example, messages that fail from `orders` topic go to `orders.DLT`.

### What Gets Stored in the DLT?

The DLT message includes:
- **Original key and value** (as-is)
- **Headers with error metadata**:
  - `kafka_dlt-exception-fqcn`: Exception class name
  - `kafka_dlt-exception-message`: Error message
  - `kafka_dlt-exception-stacktrace`: Full stack trace
  - `kafka_dlt-original-topic`: Source topic name
  - `kafka_dlt-original-partition`: Source partition
  - `kafka_dlt-original-offset`: Source offset
  - `kafka_dlt-original-timestamp`: Original message timestamp

### DLT Processing Strategies

1. **Manual review**: Operators inspect DLT messages and decide how to handle them
2. **Automated reprocessing**: A separate consumer reads the DLT and retries after fixes are deployed
3. **Alerting**: Monitor DLT message rate and alert when it exceeds a threshold
4. **Parking lot**: Move to a "parking lot" topic for long-term storage after repeated failures

---

## Retry Patterns

### Pattern 1: Blocking Retry

The consumer retries processing the same record N times before giving up. The consumer is **blocked** during retries -- no other records are processed.

```mermaid
flowchart TB
    POLL["poll()"] --> PROCESS["Process Record"]
    PROCESS -->|"Success"| COMMIT["Commit Offset"]
    PROCESS -->|"Failure"| RETRY1["Retry 1 (wait 1s)"]
    RETRY1 -->|"Success"| COMMIT
    RETRY1 -->|"Failure"| RETRY2["Retry 2 (wait 2s)"]
    RETRY2 -->|"Success"| COMMIT
    RETRY2 -->|"Failure"| RETRY3["Retry 3 (wait 4s)"]
    RETRY3 -->|"Success"| COMMIT
    RETRY3 -->|"Failure"| DLT["Send to DLT"]
    DLT --> COMMIT

    style COMMIT fill:#9f9
    style DLT fill:#f99
```

**Pros**: Simple, preserves ordering
**Cons**: Blocks the consumer, increases lag, can hit `max.poll.interval.ms` timeout

### Pattern 2: Non-Blocking Retry with Retry Topics

Failed messages are sent to dedicated retry topics with increasing delays. The original consumer continues processing new messages without blocking.

```mermaid
flowchart LR
    subgraph "Non-Blocking Retry Topology"
        IT[orders] -->|"consume"| C1[Consumer]
        C1 -->|"failure"| RT1[orders-retry-0<br/>delay: 1s]
        RT1 -->|"consume after delay"| C2[Retry Consumer 1]
        C2 -->|"failure"| RT2[orders-retry-1<br/>delay: 5s]
        RT2 -->|"consume after delay"| C3[Retry Consumer 2]
        C3 -->|"failure"| RT3[orders-retry-2<br/>delay: 30s]
        RT3 -->|"consume after delay"| C4[Retry Consumer 3]
        C4 -->|"failure"| DLT[orders-dlt]
    end

    C1 -->|"success"| OK1[Commit]
    C2 -->|"success"| OK2[Commit]
    C3 -->|"success"| OK3[Commit]
    C4 -->|"success"| OK4[Commit]

    style DLT fill:#f99
    style OK1 fill:#9f9
    style OK2 fill:#9f9
    style OK3 fill:#9f9
    style OK4 fill:#9f9
```

**Pros**: Non-blocking, original consumer keeps processing, configurable delays
**Cons**: More complex topology, message ordering is NOT preserved across retries, more topics to manage

### Spring Kafka's @RetryableTopic

Spring Kafka provides `@RetryableTopic` to implement non-blocking retry with minimal code:

```java
@RetryableTopic(
    attempts = "4",
    backoff = @Backoff(delay = 1000, multiplier = 2.0),
    dltStrategy = DltStrategy.FAIL_ON_ERROR
)
@KafkaListener(topics = "orders")
public void consume(String message) {
    // If this throws, the message goes to retry topics automatically
    processOrder(message);
}

@DltHandler
public void handleDlt(String message) {
    // Handle messages that exhausted all retries
    log.error("DLT received: {}", message);
}
```

This automatically creates:
- `orders-retry-0` (1s delay)
- `orders-retry-1` (2s delay)
- `orders-retry-2` (4s delay)
- `orders-dlt` (dead letter topic)

---

## Pause/Resume for Backpressure

### The Problem

If a consumer processes messages slower than they arrive, lag grows indefinitely. If the downstream system (database, API) is temporarily unavailable, the consumer may fail repeatedly.

### Pause/Resume Pattern

Kafka consumers support `pause(partitions)` and `resume(partitions)`:
- **Pause**: The consumer stops fetching records from the paused partitions. `poll()` returns empty for those partitions but keeps the consumer alive (heartbeats continue).
- **Resume**: Normal fetching resumes.

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> Paused: Downstream slow / unavailable
    Paused --> Running: Downstream recovered
    Paused --> Paused: poll() returns empty\n(heartbeats continue)
    Running --> Running: poll() returns records\n(normal processing)

    note right of Paused
        Consumer stays in the group.
        No rebalancing occurs.
        Offsets are not committed
        for paused partitions.
    end note
```

### Why Not Just Stop Polling?

If you stop calling `poll()`, the consumer will be kicked out of the group after `max.poll.interval.ms` (default 5 minutes), triggering a rebalance. Using `pause()` keeps the consumer alive while stopping data flow.

### Use Cases

1. **Circuit breaker**: Pause when downstream is unhealthy, resume when it recovers
2. **Rate limiting**: Pause when processing rate exceeds a threshold
3. **Backpressure**: Pause when an in-memory buffer is full
4. **Maintenance**: Temporarily stop processing without leaving the group

---

## Consumer Thread Safety

### The Golden Rule

**A KafkaConsumer is NOT thread-safe.** Only one thread may call consumer methods at a time. The consumer detects concurrent access and throws `ConcurrentModificationException`.

### Exception: `wakeup()`

The `wakeup()` method is the ONLY method safe to call from another thread. It causes the next `poll()` (or any blocking call) to throw `WakeupException`, which can be used for graceful shutdown.

### Thread Models

**Model 1: One Consumer Per Thread (Recommended)**
```
Thread-1 → Consumer-1 → Partition 0, 1
Thread-2 → Consumer-2 → Partition 2, 3
```
Simple and safe. Spring Kafka's `@KafkaListener` uses this model by default (one thread per listener container).

**Model 2: Consumer + Worker Thread Pool**
```
Consumer Thread → poll() → Submit to ThreadPool → Workers process in parallel
```
Higher throughput but complex offset management. You must not commit offsets until all workers finish processing the batch.

### Spring Kafka's `ConcurrentKafkaListenerContainerFactory`

Setting `concurrency=N` creates N consumer instances, each in its own thread, each consuming different partitions:

```java
factory.setConcurrency(3); // 3 consumer threads, partitions distributed among them
```

This is the safest way to parallelize consumption -- each thread has its own consumer instance.

---

## Consumer Metrics and Monitoring

### Key Consumer Metrics

| Metric | Description | Alert Condition |
|---|---|---|
| `records-consumed-rate` | Records consumed per second | Sudden drop |
| `records-lag-max` | Maximum lag across all partitions | > threshold |
| `records-lag` | Per-partition lag | Growing continuously |
| `fetch-latency-avg` | Average time for fetch requests | > 500ms |
| `poll-idle-ratio-avg` | Fraction of time spent idle between polls | < 0.5 (means processing is slow) |
| `commit-latency-avg` | Average offset commit latency | > 100ms |
| `rebalance-latency-avg` | Average rebalance duration | > 30s |
| `last-poll-seconds-ago` | Time since last poll | > max.poll.interval.ms / 2 |

### Consumer Lag: The Most Important Metric

Consumer lag = (latest offset in partition) - (consumer's committed offset)

```
Partition: [0] [1] [2] [3] [4] [5] [6] [7] [8] [9]
                                      ^              ^
                                      |              |
                              committed offset   latest offset
                              (position: 5)      (end: 9)

                              Lag = 9 - 5 = 4 records
```

**Monitor lag using:**
- Kafka's built-in `kafka-consumer-groups.sh --describe`
- JMX metrics: `records-lag-max`, `records-lag`
- External tools: Burrow, Kafka UI, Prometheus exporters

---

## Summary

| Pattern | When to Use | Ordering? | Blocking? |
|---|---|---|---|
| Seek operations | Replay, recovery, time-based queries | N/A | N/A |
| Manual assignment | Standby, ETL, no rebalancing needed | N/A | N/A |
| Blocking retry | Simple cases, ordering matters | Yes | Yes |
| Non-blocking retry | High throughput, ordering not critical | No | No |
| DLT | All production systems | N/A | N/A |
| Pause/Resume | Backpressure, circuit breaker | N/A | N/A |
