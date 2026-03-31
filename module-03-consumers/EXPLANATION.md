# Module 03 - Consumers & Consumer Groups

## Table of Contents

1. [Consumer Architecture & Lifecycle](#1-consumer-architecture--lifecycle)
2. [Consumer Groups](#2-consumer-groups)
3. [Partition Assignment Strategies](#3-partition-assignment-strategies)
4. [Offset Management](#4-offset-management)
5. [Consumer Rebalancing](#5-consumer-rebalancing)
6. [Deserialization](#6-deserialization)
7. [Consumer Poll Loop Internals](#7-consumer-poll-loop-internals)
8. [Consumer Configuration Deep Dive](#8-consumer-configuration-deep-dive)
9. [Official Documentation Links](#9-official-documentation-links)

---

## 1. Consumer Architecture & Lifecycle

A Kafka **consumer** is a client application that reads (consumes) records from Kafka topics. Unlike traditional message queues where messages are pushed to consumers, Kafka uses a **pull model** -- consumers actively poll the broker for new data.

### Consumer Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Created: new KafkaConsumer(props)
    Created --> Subscribed: subscribe(topics)
    Subscribed --> Polling: poll()
    Polling --> Processing: Records received
    Processing --> Committing: Process complete
    Committing --> Polling: Commit offsets
    Polling --> Rebalancing: Group membership change
    Rebalancing --> Polling: Partitions reassigned
    Polling --> Closing: close()
    Closing --> [*]
```

### Key Lifecycle Stages

| Stage | What Happens |
|-------|-------------|
| **Create** | Consumer instance created with configuration properties |
| **Subscribe** | Consumer subscribes to one or more topics; joins a consumer group |
| **Poll** | Consumer fetches records from assigned partitions |
| **Process** | Application processes the fetched records |
| **Commit** | Offsets are committed (auto or manual) to track progress |
| **Rebalance** | Partitions are redistributed when group membership changes |
| **Close** | Consumer leaves the group; triggers a final rebalance |

### Consumer Thread Safety

A KafkaConsumer is **NOT thread-safe**. Each consumer instance must be confined to a single thread. If you need parallelism, create multiple consumer instances (Spring Kafka handles this via `concurrency` setting).

The only thread-safe method is `wakeup()`, which can be called from another thread to interrupt a blocked `poll()`.

---

## 2. Consumer Groups

### What is a Consumer Group?

A **consumer group** is a set of consumers that cooperate to consume messages from one or more topics. Each partition is assigned to exactly **one consumer** within the group at any given time.

```mermaid
graph TB
    subgraph "Topic: orders (6 partitions)"
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
        P4[Partition 4]
        P5[Partition 5]
    end

    subgraph "Consumer Group: order-service"
        C1[Consumer 1]
        C2[Consumer 2]
        C3[Consumer 3]
    end

    P0 --> C1
    P1 --> C1
    P2 --> C2
    P3 --> C2
    P4 --> C3
    P5 --> C3

    style C1 fill:#4CAF50,color:#fff
    style C2 fill:#2196F3,color:#fff
    style C3 fill:#FF9800,color:#fff
```

### Why Consumer Groups Exist

1. **Scalability**: Distribute workload across multiple consumer instances
2. **Fault tolerance**: If a consumer dies, its partitions are reassigned to surviving members
3. **Parallel processing**: Each consumer processes a subset of partitions independently
4. **Pub-Sub pattern**: Multiple groups can independently consume the same topic

### Consumer Group Rules

| Rule | Explanation |
|------|-------------|
| Each partition -> exactly 1 consumer in the group | Guarantees ordering within a partition |
| Each consumer -> 0 or more partitions | A consumer may be idle if there are more consumers than partitions |
| Multiple groups -> independent consumption | Each group tracks its own offsets |
| Max useful consumers = number of partitions | Extra consumers sit idle |

### Group Coordinator and `__consumer_offsets`

The **Group Coordinator** is a broker that manages group membership and offset commits for a specific consumer group.

```mermaid
sequenceDiagram
    participant C as Consumer
    participant GC as Group Coordinator (Broker)
    participant CO as __consumer_offsets

    C->>GC: JoinGroup request
    GC->>GC: Select group leader
    GC->>C: JoinGroup response (member assignment)
    C->>GC: SyncGroup request
    GC->>C: SyncGroup response (partition assignment)

    loop Every heartbeat.interval.ms
        C->>GC: Heartbeat
        GC->>C: Heartbeat response
    end

    loop Processing
        C->>C: poll() and process records
        C->>GC: OffsetCommit request
        GC->>CO: Write to __consumer_offsets
        CO->>GC: Ack
        GC->>C: OffsetCommit response
    end
```

**`__consumer_offsets`** is an internal Kafka topic (50 partitions by default) that stores:
- Committed offsets for each `(group, topic, partition)` tuple
- Consumer group metadata (members, assignments, generation)

The group coordinator for a specific group is determined by:
```
hash(group.id) % number_of_partitions_in___consumer_offsets
```
The broker that leads that partition becomes the coordinator.

### How Partitions Are Assigned to Consumers

1. Consumer sends a **JoinGroup** request to the group coordinator
2. The coordinator selects one consumer as the **group leader**
3. The leader receives the list of all members and their subscriptions
4. The leader runs the **partition assignment strategy** and sends the result back via **SyncGroup**
5. The coordinator distributes assignments to all members

### What Happens When Consumers Join or Leave

| Event | What Happens |
|-------|-------------|
| **Consumer joins** | Triggers rebalance; partitions redistributed to include the new member |
| **Consumer leaves gracefully** (`close()`) | Triggers rebalance; its partitions reassigned to remaining members |
| **Consumer crashes** | Detected when heartbeats stop (after `session.timeout.ms`); triggers rebalance |
| **Consumer too slow** | Detected when `poll()` not called within `max.poll.interval.ms`; evicted from group |

---

## 3. Partition Assignment Strategies

The assignment strategy determines **how partitions are distributed** among consumers in a group.

### RangeAssignor (Default before Kafka 3.0)

Assigns contiguous ranges of partitions per topic to each consumer.

```
Topic A: [0, 1, 2, 3, 4, 5, 6, 7, 8]  (9 partitions, 3 consumers)

Consumer 1: [0, 1, 2]    (9/3 = 3 partitions)
Consumer 2: [3, 4, 5]
Consumer 3: [6, 7, 8]

With uneven distribution (7 partitions, 3 consumers):
Consumer 1: [0, 1, 2]    (7/3 = 2 + remainder gets 1 extra)
Consumer 2: [3, 4]
Consumer 3: [5, 6]
```

**Pros**: Preserves partition locality per topic
**Cons**: Uneven distribution when subscribing to multiple topics (Consumer 1 always gets the extra partition from every topic)

### RoundRobinAssignor

Distributes partitions one at a time, round-robin across consumers.

```
Topics: A(3 partitions), B(3 partitions), 2 consumers

Consumer 1: [A-0, A-2, B-1]
Consumer 2: [A-1, B-0, B-2]
```

**Pros**: Even distribution across all topics
**Cons**: Every rebalance can move many partitions (no stickiness)

### StickyAssignor

Like RoundRobin, but tries to **minimize partition movement** during rebalancing.

```
Before rebalance (3 consumers):
  C1: [A-0, A-3, B-1]
  C2: [A-1, A-4, B-2]
  C3: [A-2, A-5, B-0]

C3 leaves. StickyAssignor redistributes ONLY C3's partitions:
  C1: [A-0, A-3, B-1, A-2]     <- gained A-2 from C3
  C2: [A-1, A-4, B-2, A-5, B-0] <- gained A-5, B-0 from C3

RoundRobin would redistribute ALL partitions:
  C1: [A-0, A-2, A-4, B-0, B-2]  <- everything reshuffled
  C2: [A-1, A-3, A-5, B-1]       <- everything reshuffled
```

**Pros**: Minimizes partition movement, reducing rebalance overhead
**Cons**: Still uses eager rebalancing (stop-the-world)

### CooperativeStickyAssignor (Recommended)

Combines sticky assignment with **cooperative (incremental) rebalancing**.

```mermaid
graph LR
    subgraph "Eager Rebalance"
        E1[Revoke ALL partitions] --> E2[Reassign ALL partitions]
        E3[⚠️ ALL consumers stop]
    end

    subgraph "Cooperative Rebalance"
        C1[Revoke ONLY affected partitions] --> C2[Reassign ONLY affected partitions]
        C3[✅ Unaffected consumers continue]
    end
```

**Pros**: No stop-the-world pauses; unaffected consumers keep processing; minimal movement
**Cons**: May require multiple rebalance rounds; slightly more complex protocol

### Comparison Table

| Strategy | Distribution | Stickiness | Rebalance Type | Best For |
|----------|-------------|------------|----------------|----------|
| RangeAssignor | Per-topic ranges | None | Eager | Co-partitioned topics |
| RoundRobinAssignor | Global round-robin | None | Eager | Even distribution |
| StickyAssignor | Balanced | Yes | Eager | Minimizing movement |
| **CooperativeStickyAssignor** | Balanced | Yes | **Cooperative** | **Production use** |

---

## 4. Offset Management

### What Are Offsets?

An **offset** is a sequential, immutable ID assigned to each record within a partition. Consumers use offsets to track their position -- which records they have already consumed.

```
Partition 0:  [0] [1] [2] [3] [4] [5] [6] [7] [8] [9]
                                   ^                 ^
                            committed offset    log-end offset
                            (last processed)    (latest record)
```

- **Current offset**: The next record the consumer will fetch on the next `poll()`
- **Committed offset**: Stored in `__consumer_offsets`; the "checkpoint" position
- **Log-end offset**: The offset of the newest record in the partition
- **Lag**: `log-end offset - committed offset` = how far behind the consumer is

### Auto Commit vs Manual Commit

#### Auto Commit (`enable.auto.commit=true`)

```mermaid
sequenceDiagram
    participant C as Consumer
    participant K as Kafka Broker

    C->>K: poll() returns records [offset 0-9]
    Note over C: Process records...
    Note over C: auto.commit.interval.ms elapsed
    C->>K: poll() -- triggers auto-commit of offset 10
    K->>C: Next batch of records
    Note over C: ⚠️ If crash between processing and auto-commit: DATA LOSS
    Note over C: ⚠️ If crash after auto-commit but during processing: DUPLICATES
```

**Configuration**:
```properties
enable.auto.commit=true
auto.commit.interval.ms=5000   # Commit every 5 seconds (default)
```

**Problem**: You have no control over when offsets are committed relative to processing.

#### Manual Commit (`enable.auto.commit=false`)

You explicitly call `commitSync()` or `commitAsync()` after processing.

```mermaid
sequenceDiagram
    participant C as Consumer
    participant K as Kafka Broker

    C->>K: poll() returns records [offset 0-9]
    Note over C: Process record 0
    Note over C: Process record 1
    Note over C: ...
    Note over C: Process record 9
    C->>K: commitSync(offset=10)
    K->>C: Commit acknowledged
    Note over C: ✅ Offsets committed AFTER processing = at-least-once
```

### commitSync() vs commitAsync()

| Aspect | `commitSync()` | `commitAsync()` |
|--------|---------------|-----------------|
| **Blocking** | Yes -- waits for broker response | No -- returns immediately |
| **Retries** | Automatically retries on failure | No retries (stale offset risk) |
| **Throughput** | Lower (blocks the poll loop) | Higher (non-blocking) |
| **Safety** | Guaranteed commit or exception | May silently fail |
| **Use when** | Processing critical data | High-throughput, loss-tolerant |

**Best practice**: Use `commitAsync()` during normal processing, and `commitSync()` before shutdown or rebalance (in `onPartitionsRevoked`).

### Commit Strategies and Delivery Semantics

#### At-Most-Once (commit BEFORE processing)

```
1. poll()          -> get records
2. commitSync()    -> commit offsets immediately
3. process()       -> process records
   If crash at step 3: records are lost (offset already committed)
```

Fast, but accepts data loss. Suitable for non-critical metrics or logging.

#### At-Least-Once (commit AFTER processing)

```
1. poll()          -> get records
2. process()       -> process records
3. commitSync()    -> commit offsets after processing
   If crash at step 2: records are redelivered (offset not committed)
```

Safe, but may produce duplicates. Make your processing **idempotent** (e.g., upsert with unique ID).

#### Exactly-Once

Achieved through one of:

1. **Kafka Transactions**: Producer writes + consumer offset commit in a single atomic transaction
   - Requires `transactional.id` on producer, `isolation.level=read_committed` on consumer
   - Only works for Kafka-to-Kafka pipelines

2. **Idempotent Consumer**: Write results to an external system using a unique identifier
   - Use the record's `(topic, partition, offset)` as a dedup key
   - Check-and-write in a single transaction in the external system

```mermaid
graph TD
    A[Consumer polls records] --> B{Delivery Semantic?}
    B -->|At-Most-Once| C[Commit offset]
    C --> D[Process record]
    D --> E[If crash: data lost]

    B -->|At-Least-Once| F[Process record]
    F --> G[Commit offset]
    G --> H[If crash: record redelivered]

    B -->|Exactly-Once| I[Begin transaction]
    I --> J[Process record + Commit offset atomically]
    J --> K[Commit transaction]
    K --> L[If crash: transaction rolled back, record redelivered]

    style E fill:#f44336,color:#fff
    style H fill:#FF9800,color:#fff
    style L fill:#4CAF50,color:#fff
```

---

## 5. Consumer Rebalancing

### What Triggers a Rebalance?

- A new consumer joins the group
- An existing consumer leaves (graceful `close()` or crash detected)
- A consumer is evicted (`max.poll.interval.ms` exceeded)
- New partitions are added to a subscribed topic
- A subscribed topic is created (if using pattern subscription)

### Eager Rebalancing (Stop-the-World)

Used by: `RangeAssignor`, `RoundRobinAssignor`, `StickyAssignor`

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant C3 as Consumer 3 (new)
    participant GC as Group Coordinator

    Note over C1,C2: Normal processing...
    C3->>GC: JoinGroup
    GC->>C1: Revoke ALL partitions
    GC->>C2: Revoke ALL partitions
    Note over C1,C2: ⛔ STOPPED - no processing
    GC->>GC: Run assignment strategy
    GC->>C1: Assign [P0, P1]
    GC->>C2: Assign [P2, P3]
    GC->>C3: Assign [P4, P5]
    Note over C1,C3: Resume processing
```

**Problem**: ALL consumers stop processing during rebalance, even if their partitions don't change.

### Cooperative / Incremental Rebalancing

Used by: `CooperativeStickyAssignor`

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant C3 as Consumer 3 (new)
    participant GC as Group Coordinator

    Note over C1,C2: Normal processing...
    C3->>GC: JoinGroup

    Note over GC: Round 1: Identify partitions to move
    GC->>C2: Revoke ONLY [P4] (needs to move to C3)
    Note over C1: ✅ Continues processing [P0, P1]
    Note over C2: ✅ Continues processing [P2, P3] (only P4 revoked)

    Note over GC: Round 2: Assign revoked partitions
    GC->>C3: Assign [P4]
    Note over C1,C3: All consumers processing
```

**Benefit**: Only affected partitions stop; total downtime is drastically reduced.

### ConsumerRebalanceListener

Spring Kafka provides `ConsumerAwareRebalanceListener` to hook into rebalance events:

```java
public interface ConsumerRebalanceListener {
    void onPartitionsRevoked(Collection<TopicPartition> partitions);
    void onPartitionsAssigned(Collection<TopicPartition> partitions);
    void onPartitionsLost(Collection<TopicPartition> partitions);  // since Kafka 2.4
}
```

| Callback | When Called | What To Do |
|----------|-----------|------------|
| `onPartitionsRevoked` | Before partitions are taken away | Commit offsets, flush buffers |
| `onPartitionsAssigned` | After new partitions are given | Initialize state, optionally seek |
| `onPartitionsLost` | Partitions ungracefully removed (crash) | Cleanup only (no commits) |

### Session, Heartbeat, and Poll Interval

```mermaid
graph LR
    subgraph "Timing Configuration"
        HB["heartbeat.interval.ms<br/>(default: 3s)<br/>How often heartbeats sent"]
        ST["session.timeout.ms<br/>(default: 45s)<br/>Max silence before declared dead"]
        MP["max.poll.interval.ms<br/>(default: 5min)<br/>Max gap between poll() calls"]
    end

    HB -->|"Should be < 1/3 of"| ST
    ST -->|"Detects"| CRASH[Consumer Crash]
    MP -->|"Detects"| SLOW[Slow Processing]

    CRASH --> REBALANCE[Trigger Rebalance]
    SLOW --> REBALANCE
```

| Property | Default | Purpose |
|----------|---------|---------|
| `session.timeout.ms` | 45000 (45s) | Time without heartbeat before consumer is declared dead |
| `heartbeat.interval.ms` | 3000 (3s) | Frequency of heartbeats to coordinator. Must be < session.timeout / 3 |
| `max.poll.interval.ms` | 300000 (5min) | Max time between `poll()` calls. If exceeded, consumer is evicted |

**Tuning guidelines**:
- **Slow processing?** Increase `max.poll.interval.ms` or decrease `max.poll.records`
- **Frequent false rebalances?** Increase `session.timeout.ms`
- **Want faster failure detection?** Decrease `session.timeout.ms` (but risk false positives)
- Always keep `heartbeat.interval.ms` < `session.timeout.ms / 3`

---

## 6. Deserialization

Kafka stores everything as byte arrays. Deserializers convert bytes back to Java objects.

### Built-in Deserializers

| Deserializer | Class | Use Case |
|-------------|-------|----------|
| String | `StringDeserializer` | Plain text, JSON strings |
| Integer | `IntegerDeserializer` | Numeric keys |
| Long | `LongDeserializer` | Numeric keys/values |
| ByteArray | `ByteArrayDeserializer` | Raw binary data |
| ByteBuffer | `ByteBufferDeserializer` | NIO buffers |

### JsonDeserializer (Spring Kafka)

```java
// Option 1: In consumer properties
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.kafka.model");
props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, "com.kafka.model.Order");

// Option 2: Programmatic
new DefaultKafkaConsumerFactory<>(props,
    new StringDeserializer(),
    new JsonDeserializer<>(Order.class));
```

### Custom Deserializer

```java
public class OrderDeserializer implements Deserializer<Order> {
    private ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Order deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, Order.class);
        } catch (IOException e) {
            throw new SerializationException("Error deserializing Order", e);
        }
    }
}
```

**Important**: Deserialization errors are NOT retryable. Configure `ErrorHandlingDeserializer` to catch them gracefully and route to a DLT instead of crashing the consumer.

---

## 7. Consumer Poll Loop Internals

The `poll()` method is the heart of Kafka consumption. Here is what happens inside:

```mermaid
flowchart TD
    A[consumer.poll timeout] --> B{Has coordinator?}
    B -->|No| C[Find group coordinator]
    C --> B
    B -->|Yes| D{Is group joined?}
    D -->|No| E[Send JoinGroup]
    E --> F[Receive assignment]
    F --> D
    D -->|Yes| G{Need to send heartbeat?}
    G -->|Yes| H[Send heartbeat]
    H --> I{Fetch data available?}
    G -->|No| I
    I -->|Yes| J[Return cached records]
    I -->|No| K[Send Fetch request to broker]
    K --> L{Wait for response}
    L -->|Data received| M[Decompress + deserialize]
    M --> N[Return ConsumerRecords]
    L -->|Timeout| O[Return empty records]
    N --> P{Auto-commit enabled?}
    O --> P
    P -->|Yes & interval elapsed| Q[Commit offsets]
    Q --> A
    P -->|No| A
```

### Key Points About `poll()`

1. **`poll()` must be called regularly** -- it sends heartbeats. If `max.poll.interval.ms` passes between calls, the consumer is evicted.

2. **`poll()` returns a batch** -- up to `max.poll.records` records from multiple partitions.

3. **Fetching is asynchronous** -- `poll()` returns already-fetched data from an internal buffer. The actual fetch request was sent in the background during the previous `poll()`.

4. **First `poll()` triggers group join** -- subscription alone does not join the group.

---

## 8. Consumer Configuration Deep Dive

### Fetch Tuning Parameters

| Property | Default | Description |
|----------|---------|-------------|
| `fetch.min.bytes` | 1 | Minimum bytes broker returns per fetch. Higher = more batching, more latency |
| `fetch.max.wait.ms` | 500 | Max time broker waits if `fetch.min.bytes` not met |
| `max.poll.records` | 500 | Max records returned per `poll()` call |
| `max.partition.fetch.bytes` | 1048576 (1MB) | Max bytes fetched per partition per request |
| `fetch.max.bytes` | 52428800 (50MB) | Max bytes fetched per request across all partitions |

### Tuning for Different Workloads

**High Throughput (logs, metrics)**:
```properties
fetch.min.bytes=65536           # Wait for 64KB before returning
fetch.max.wait.ms=1000          # Wait up to 1 second
max.poll.records=1000           # Large batches
max.partition.fetch.bytes=2097152  # 2MB per partition
```

**Low Latency (real-time processing)**:
```properties
fetch.min.bytes=1               # Return immediately
fetch.max.wait.ms=100           # Don't wait long
max.poll.records=10             # Small batches for fast processing
```

**Slow Processing (complex transformations)**:
```properties
max.poll.records=10             # Small batches
max.poll.interval.ms=600000     # 10 minutes between polls
session.timeout.ms=60000        # Longer session timeout
```

---

## 9. Official Documentation Links

- [Kafka Consumer Javadoc](https://kafka.apache.org/documentation/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [Consumer Configuration Reference](https://kafka.apache.org/documentation/#consumerconfigs)
- [Consumer Group Protocol (KIP-848)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [Cooperative Rebalancing (KIP-429)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol)
- [Spring Kafka Documentation](https://docs.spring.io/spring-kafka/reference/)
- [Spring Kafka @KafkaListener](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation.html)
- [Exactly-Once Semantics](https://kafka.apache.org/documentation/#semantics)
- [Consumer Design Patterns (Confluent)](https://developer.confluent.io/courses/apache-kafka/consumers-hands-on/)
