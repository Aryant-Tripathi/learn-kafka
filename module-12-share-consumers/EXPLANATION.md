# Module 12 - Kafka Share Consumers (KIP-932)

> **Kafka Version**: 4.0+ (Early Access in 3.7+)
> **KIP Reference**: [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
> **Status**: Released as Early Access in Apache Kafka 4.0

---

## Table of Contents

1. [The Problem Share Groups Solve](#1-the-problem-share-groups-solve)
2. [What is a Share Group?](#2-what-is-a-share-group)
3. [Share Consumer Architecture](#3-share-consumer-architecture)
4. [How Share Groups Work Internally](#4-how-share-groups-work-internally)
5. [Configuration](#5-configuration)
6. [Share Groups vs Consumer Groups vs Queue Systems](#6-share-groups-vs-consumer-groups-vs-queue-systems)
7. [Limitations and Trade-offs](#7-limitations-and-trade-offs)
8. [Use Cases](#8-use-cases)

---

## 1. The Problem Share Groups Solve

### 1.1 The Partition-Consumer Binding Problem

In traditional Kafka consumer groups, there is a **fundamental constraint**: each partition is assigned to exactly one consumer within a group. This means:

- If a topic has **6 partitions** and you have **8 consumers**, 2 consumers sit **completely idle**
- If a topic has **6 partitions** and you need **20 workers** to keep up with processing, you are **stuck at 6**
- Scaling consumers beyond the partition count provides **zero benefit**

```
Traditional Consumer Group (6 partitions, 8 consumers):

  Partition-0 ──> Consumer-1  (assigned)
  Partition-1 ──> Consumer-2  (assigned)
  Partition-2 ──> Consumer-3  (assigned)
  Partition-3 ──> Consumer-4  (assigned)
  Partition-4 ──> Consumer-5  (assigned)
  Partition-5 ──> Consumer-6  (assigned)
                  Consumer-7  (IDLE - no partition available!)
                  Consumer-8  (IDLE - no partition available!)
```

### 1.2 The Work Queue Problem

Many real-world systems need a **work queue** pattern:

- A pool of **tasks/jobs** is produced to a topic
- Multiple **workers** should pick up tasks independently
- If a worker **fails**, the task should be **retried** by another worker
- Workers should process tasks **as fast as possible**, regardless of partition count
- **Order does not matter** -- any worker can handle any task

This is exactly what systems like **RabbitMQ**, **Amazon SQS**, and **Redis queues** provide natively. But Kafka's consumer group model was never designed for this.

### 1.3 Workarounds Before KIP-932

Before share groups, teams used several painful workarounds:

#### Workaround 1: Over-Partitioning

Create topics with a very large number of partitions (e.g., 100+ or even 1000+) to allow more consumers.

**Problems:**
- Massive metadata overhead on brokers
- Slower leader elections and rebalances
- More open file handles on brokers
- Wasted resources when you don't actually need that many consumers
- You still have a hard upper limit

#### Workaround 2: External Work Queue

Use Kafka as a transport layer, then fan out into RabbitMQ, SQS, or a database-backed queue for actual work distribution.

**Problems:**
- Two systems to maintain, monitor, and operate
- Data duplication and synchronization complexity
- Loss of Kafka's durability guarantees
- Additional infrastructure cost
- Increased end-to-end latency

#### Workaround 3: Application-Level Load Balancing

Have one consumer read from Kafka and distribute work to a thread pool or downstream workers.

**Problems:**
- Single point of failure (the dispatcher consumer)
- Complex offset management (when do you commit?)
- Back-pressure handling becomes your problem
- Difficult to handle worker failures correctly

```mermaid
graph TB
    subgraph "Workaround 1: Over-Partitioning"
        T1["Topic with 100+ Partitions"]
        T1 --> C1["Consumer 1"]
        T1 --> C2["Consumer 2"]
        T1 --> C3["..."]
        T1 --> C4["Consumer N"]
        style T1 fill:#ffcccc
    end

    subgraph "Workaround 2: External Queue"
        K["Kafka Topic"]
        K --> Bridge["Bridge Consumer"]
        Bridge --> RMQ["RabbitMQ / SQS"]
        RMQ --> W1["Worker 1"]
        RMQ --> W2["Worker 2"]
        RMQ --> W3["Worker N"]
        style Bridge fill:#ffcccc
    end

    subgraph "Workaround 3: App-Level LB"
        K2["Kafka Topic"]
        K2 --> Disp["Dispatcher Consumer"]
        Disp --> Pool["Thread Pool"]
        Pool --> T2["Thread 1"]
        Pool --> T3["Thread 2"]
        Pool --> T4["Thread N"]
        style Disp fill:#ffcccc
    end
```

### 1.4 The Core Insight

The root cause of all these issues is that **traditional consumer groups conflate two concerns**:

1. **Partition assignment** -- deciding which consumer reads which partition
2. **Work distribution** -- deciding which consumer processes which record

For ordered event streaming, coupling these makes sense. For work queues, it is an unnecessary constraint. **KIP-932 decouples them.**

---

## 2. What is a Share Group?

### 2.1 Definition

A **Share Group** is a new type of consumer group introduced in KIP-932 where:

- Multiple consumers can **read from the same partition simultaneously**
- Individual records are **distributed** among share group members (not broadcast)
- Consumers **acknowledge records individually** (per-record acknowledgment, not offset-based)
- Failed records can be **redelivered** to other consumers in the group

Think of it as bringing **queue semantics** to Kafka while keeping Kafka's storage, durability, and ecosystem.

### 2.2 Share Group vs Consumer Group Comparison

| Feature | Consumer Group | Share Group |
|---------|---------------|-------------|
| **Partition assignment** | Each partition -> exactly one consumer | Each partition -> shared by all consumers |
| **Max useful consumers** | Number of partitions | Unlimited (no partition binding) |
| **Acknowledgment** | Offset-based (commit offset N means all records <= N are done) | Per-record (each record acknowledged individually) |
| **Ordering** | Guaranteed within partition | **No ordering guarantee** |
| **Record redelivery** | Not natively supported (need DLT/retry topics) | Built-in (RELEASE sends record back to Available) |
| **Use case** | Event streaming, CDC, log aggregation | Work queues, task distribution, load balancing |
| **Delivery semantics** | At-most-once / at-least-once / exactly-once | At-least-once (with per-record ack) |
| **group.type** | `consumer` (or `classic`) | `share` |
| **API class** | `KafkaConsumer` | `KafkaShareConsumer` |
| **Offset commit** | Consumer commits offsets | Broker tracks per-record state |
| **Rebalance protocol** | Range / RoundRobin / Sticky / Cooperative | No rebalancing needed (all share all partitions) |

### 2.3 The Key Mental Model

```mermaid
graph LR
    subgraph "Traditional Consumer Group"
        direction TB
        P0["Partition 0"] --> CA["Consumer A"]
        P1["Partition 1"] --> CB["Consumer B"]
        P2["Partition 2"] --> CC["Consumer C"]
    end

    subgraph "Share Group"
        direction TB
        SP0["Partition 0"] --> SA["Consumer A"]
        SP0 --> SB["Consumer B"]
        SP0 --> SC["Consumer C"]
        SP1["Partition 1"] --> SA
        SP1 --> SB
        SP1 --> SC
        SP2["Partition 2"] --> SA
        SP2 --> SB
        SP2 --> SC
    end
```

**Consumer Group**: Each consumer "owns" specific partitions. Records from partition 0 always go to Consumer A.

**Share Group**: All consumers can receive records from any partition. The broker distributes records among consumers. No consumer "owns" a partition.

### 2.4 Analogy: Restaurant Orders

Imagine a restaurant kitchen:

- **Consumer Group** = Each chef handles a specific station (grill, salad, dessert). Orders for the grill always go to the grill chef. If the grill chef is slow, orders pile up, even if the salad chef is free.

- **Share Group** = All chefs are generalists. Incoming orders go to whichever chef is available. If one chef is slow, others pick up the slack. If a chef drops an order, another chef can redo it.

---

## 3. Share Consumer Architecture

### 3.1 The ShareConsumer API

KIP-932 introduces a new Java API class: `KafkaShareConsumer<K, V>`. It does **not** extend `KafkaConsumer`. It is a separate class with a different interface because the semantics are fundamentally different.

```java
// Traditional Consumer
KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
consumer.subscribe(List.of("my-topic"));
ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
consumer.commitSync(); // offset-based

// Share Consumer
KafkaShareConsumer<String, String> shareConsumer = new KafkaShareConsumer<>(props);
shareConsumer.subscribe(List.of("my-topic"));
ConsumerRecords<String, String> records = shareConsumer.poll(Duration.ofMillis(100));
shareConsumer.acknowledge(record);             // per-record: ACCEPT
shareConsumer.acknowledge(record, AcknowledgeType.REJECT);  // per-record: REJECT
shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);  // per-record: RELEASE
```

Key API differences:

| Method | KafkaConsumer | KafkaShareConsumer |
|--------|--------------|-------------------|
| `subscribe(topics)` | Yes | Yes |
| `poll(duration)` | Yes | Yes |
| `commitSync/Async()` | Yes | **No** (not applicable) |
| `acknowledge(record)` | **No** | Yes (ACCEPT) |
| `acknowledge(record, type)` | **No** | Yes (ACCEPT/REJECT/RELEASE) |
| `seek() / seekToBeginning()` | Yes | **No** (not applicable) |
| `assign(partitions)` | Yes | **No** (share groups don't allow manual assignment) |
| `pause() / resume()` | Yes | **No** |
| `close()` | Yes | Yes |

### 3.2 Record State Machine

Every record in a share group goes through a state machine. This is the **heart** of how share groups work.

```mermaid
stateDiagram-v2
    [*] --> Available : Record produced to topic

    Available --> Acquired : Consumer polls record
    note right of Acquired : Lock held by specific consumer\nLock has a timeout

    Acquired --> Acknowledged : Consumer calls acknowledge(ACCEPT)\nor implicit ack on next poll
    Acquired --> Available : Consumer calls acknowledge(RELEASE)\nor lock times out\nor consumer crashes
    Acquired --> Archived : Consumer calls acknowledge(REJECT)\nor max delivery attempts exceeded

    Acknowledged --> [*] : Record fully processed\nStart Share Partition Offset advances

    Available --> Archived : Max delivery count exceeded\n(after cycling through Available → Acquired → Released)

    Archived --> [*] : Record given up on\nLogged / sent to DLT by application
```

#### State Definitions

| State | Description |
|-------|-------------|
| **Available** | Record is ready to be delivered to a consumer. It has either just been produced, or was released/timed out from a previous acquisition. |
| **Acquired** | Record has been delivered to a specific consumer via `poll()`. A **lock** is held on this record for that consumer. Other consumers will NOT receive this record while the lock is held. |
| **Acknowledged** | Record has been successfully processed. The consumer called `acknowledge(record)` or `acknowledge(record, ACCEPT)`. The record will not be delivered again. |
| **Archived** | Record has been permanently rejected. Either the consumer explicitly called `acknowledge(record, REJECT)`, or the record exceeded the maximum delivery attempts. The record will not be delivered again. |

#### Acknowledgment Types

| Type | Effect | When to Use |
|------|--------|-------------|
| **ACCEPT** | Moves record to Acknowledged state. Record is "done." | Successfully processed the record |
| **REJECT** | Moves record to Archived state. Record is permanently skipped. | Poison pill / permanently unprocessable record |
| **RELEASE** | Moves record back to Available state for another consumer to pick up. | Temporary failure, want to retry on a different consumer |

### 3.3 Acquisition Lock

When a consumer receives a record via `poll()`, the broker places an **acquisition lock** on that record:

- The lock is held by a specific consumer for a specific duration (`share.record.lock.duration.ms`)
- While locked, **no other consumer** in the share group receives this record
- If the consumer **acknowledges** the record before the lock expires, the lock is released
- If the consumer **crashes** or the lock **times out**, the record returns to **Available** state

```mermaid
sequenceDiagram
    participant Broker
    participant Consumer1 as Consumer 1
    participant Consumer2 as Consumer 2

    Note over Broker: Record R1 is Available

    Consumer1->>Broker: poll()
    Broker->>Consumer1: Record R1 (state: Acquired, lock started)
    Note over Broker: R1 lock timeout = 30s

    Consumer2->>Broker: poll()
    Note over Broker: R1 is locked by Consumer1, skip it
    Broker->>Consumer2: (other records, not R1)

    alt Consumer1 acknowledges in time
        Consumer1->>Broker: acknowledge(R1, ACCEPT)
        Note over Broker: R1 → Acknowledged ✓
    else Consumer1 crashes / lock times out
        Note over Broker: Lock expired! R1 → Available
        Consumer2->>Broker: poll()
        Broker->>Consumer2: Record R1 (redelivered!)
        Consumer2->>Broker: acknowledge(R1, ACCEPT)
        Note over Broker: R1 → Acknowledged ✓
    end
```

### 3.4 Delivery Count and Max Delivery Attempts

Each record tracks a **delivery count** -- how many times it has been delivered to any consumer. This prevents "poison pill" messages from cycling forever:

- Every time a record moves from Available to Acquired, `delivery_count++`
- When `delivery_count > share.group.max.delivery.count`, the record moves to **Archived**
- Default max delivery count is **5**
- Applications should monitor archived records and implement their own dead-letter handling

```mermaid
graph TD
    R["Record R1<br/>delivery_count = 0"] -->|"poll() by Consumer A"| A1["Acquired by A<br/>delivery_count = 1"]
    A1 -->|"A crashes / releases"| AV1["Available<br/>delivery_count = 1"]
    AV1 -->|"poll() by Consumer B"| A2["Acquired by B<br/>delivery_count = 2"]
    A2 -->|"B releases"| AV2["Available<br/>delivery_count = 2"]
    AV2 -->|"poll() by Consumer C"| A3["Acquired by C<br/>delivery_count = 3"]
    A3 -->|"C releases"| AV3["Available<br/>delivery_count = 3"]
    AV3 -->|"poll() by Consumer A"| A4["Acquired by A<br/>delivery_count = 4"]
    A4 -->|"A releases"| AV4["Available<br/>delivery_count = 4"]
    AV4 -->|"poll() by Consumer B"| A5["Acquired by B<br/>delivery_count = 5"]
    A5 -->|"B releases"| ARCH["ARCHIVED<br/>Max delivery count exceeded!<br/>Record will NOT be retried"]

    style ARCH fill:#ff6666,color:#fff
```

### 3.5 In-Flight Records Tracking

The broker maintains an **in-flight record buffer** for each share-partition. This tracks:

- Which records are in **Available** state (ready to be delivered)
- Which records are in **Acquired** state (delivered to a consumer, lock held)
- Which records are in **Acknowledged** state (done)
- Which records are in **Archived** state (rejected/max attempts)
- The **Share-Partition Start Offset (SPSO)** -- the lowest offset that still has unacknowledged records

```
Share-Partition State Buffer (example):

Offset:   100   101   102   103   104   105   106   107   108   109
State:    ACK   ACK   ACQ   ACK   AVL   ACQ   AVL   AVL   AVL   AVL
           ✓     ✓    🔒    ✓     ○     🔒    ○     ○     ○     ○

SPSO (Start Offset) = 102 (first non-acknowledged offset)

Legend: ACK = Acknowledged, ACQ = Acquired (locked), AVL = Available
```

The SPSO advances when all records from the start are acknowledged. In the example above, once offset 102 is acknowledged, the SPSO jumps to 104 (the next non-acknowledged offset). This is how the broker knows which records can be garbage collected.

---

## 4. How Share Groups Work Internally

### 4.1 Share-Group Coordinator

Share groups reuse and extend Kafka's existing **Group Coordinator** mechanism:

- Each share group has a **coordinator** on one of the brokers
- The coordinator is determined by hashing the group ID (same as consumer groups)
- The coordinator manages group membership and record state
- Unlike consumer groups, there is **no partition assignment phase** -- all consumers can read from all subscribed partitions

```mermaid
graph TB
    subgraph "Kafka Cluster"
        B1["Broker 1<br/>(Share-Group Coordinator<br/>for group 'task-workers')"]
        B2["Broker 2<br/>(Partition Leader for P0)"]
        B3["Broker 3<br/>(Partition Leader for P1)"]
    end

    subgraph "Share Group: task-workers"
        SC1["Share Consumer 1"]
        SC2["Share Consumer 2"]
        SC3["Share Consumer 3"]
    end

    SC1 -.->|"Heartbeat/membership"| B1
    SC2 -.->|"Heartbeat/membership"| B1
    SC3 -.->|"Heartbeat/membership"| B1

    SC1 -->|"Fetch + Ack"| B2
    SC2 -->|"Fetch + Ack"| B2
    SC3 -->|"Fetch + Ack"| B2
    SC1 -->|"Fetch + Ack"| B3
    SC2 -->|"Fetch + Ack"| B3
    SC3 -->|"Fetch + Ack"| B3
```

### 4.2 The `__share_group_state` Internal Topic

Share groups introduce a new internal topic: `__share_group_state`. This topic is analogous to `__consumer_offsets` but tracks per-record state instead of per-partition offsets.

**What it stores:**
- Per-record states (Available, Acquired, Acknowledged, Archived) for each share-partition
- Acquisition locks (which consumer holds which record, lock expiry time)
- Delivery counts for each record
- Share-Partition Start Offset (SPSO)

**How it works:**
- The **Share-Partition Leader** (the broker that leads a given partition) maintains an in-memory state for share-partition records
- Periodically, this state is **persisted** to the `__share_group_state` topic for durability
- On broker restart, state is rebuilt from this topic
- The topic is compacted to avoid unbounded growth

```mermaid
graph LR
    subgraph "Broker (Partition Leader)"
        IM["In-Memory State<br/>Per-record states<br/>Acquisition locks<br/>Delivery counts"]
        PL["Share-Partition Logic"]
        PL --> IM
    end

    subgraph "Internal Topic"
        SGS["__share_group_state<br/>(compacted)"]
    end

    IM -->|"Periodic persist"| SGS
    SGS -->|"Recovery on restart"| IM

    C1["Share Consumer"] -->|"poll()"| PL
    C1 -->|"acknowledge()"| PL
    PL -->|"Deliver records"| C1
```

### 4.3 Share-Partition Leader

For each topic-partition that a share group subscribes to, the **partition leader broker** also acts as the **Share-Partition Leader**:

- It maintains the in-memory record state buffer
- It handles fetch requests from share consumers, returning only **Available** records
- It processes acknowledgments and updates record states
- It manages lock timeouts (transitions Acquired -> Available on timeout)
- It persists state snapshots to `__share_group_state`

This co-location of partition leadership and share-partition state management avoids an extra network hop.

### 4.4 Record Assignment to Consumers

Within a share-partition, records are distributed to consumers in a **round-robin-like** fashion:

1. Consumer A calls `poll()` -- broker gives it a batch of Available records (e.g., offsets 100-109), marks them as Acquired by A
2. Consumer B calls `poll()` -- broker gives it the next batch of Available records (e.g., offsets 110-119), marks them as Acquired by B
3. Consumer C calls `poll()` -- broker gives it the next batch (e.g., offsets 120-129), marks them as Acquired by C
4. Consumer A finishes, acknowledges, calls `poll()` again -- gets next batch (130-139)
5. ...and so on

If Consumer B crashes or releases its records, offsets 110-119 become Available again and can be given to Consumer A or C on their next `poll()`.

```mermaid
sequenceDiagram
    participant B as Broker (Partition Leader)
    participant A as Consumer A
    participant BConsumer as Consumer B
    participant C as Consumer C

    Note over B: Records 100-129 are Available

    A->>B: poll()
    B->>A: Records 100-109 (Acquired by A)

    BConsumer->>B: poll()
    B->>BConsumer: Records 110-119 (Acquired by B)

    C->>B: poll()
    B->>C: Records 120-129 (Acquired by C)

    A->>B: acknowledge(100-109, ACCEPT)
    Note over B: 100-109: Acknowledged ✓

    Note over BConsumer: Consumer B CRASHES! 💥
    Note over B: Lock timeout on 110-119...<br/>110-119 → Available

    C->>B: acknowledge(120-129, ACCEPT)
    Note over B: 120-129: Acknowledged ✓

    A->>B: poll()
    B->>A: Records 110-119 (redelivered!) + 130-139

    A->>B: acknowledge(110-119 + 130-139, ACCEPT)
    Note over B: All records processed ✓
```

### 4.5 No Consumer-Side Offset Commits

This is a fundamental difference from traditional consumer groups:

**Consumer Group**: The consumer tracks its position (offset) and periodically commits it. The broker only stores the committed offset. The consumer decides what is "done."

**Share Group**: The broker tracks per-record state. The consumer sends acknowledgments, but the broker is the source of truth. The consumer never calls `commitSync()` or `commitAsync()`. There is no concept of "current offset" for a share consumer.

```mermaid
graph TB
    subgraph "Consumer Group Model"
        CG_C["Consumer"] -->|"commitSync(offset=150)"| CG_B["Broker"]
        CG_B -->|"Store in __consumer_offsets"| CG_CO["__consumer_offsets<br/>group=mygroup, partition=0, offset=150"]
        CG_NOTE["Meaning: all records up to 150 are done"]
    end

    subgraph "Share Group Model"
        SG_C["Share Consumer"] -->|"acknowledge(record@107, ACCEPT)<br/>acknowledge(record@108, RELEASE)<br/>acknowledge(record@109, REJECT)"| SG_B["Broker"]
        SG_B -->|"Update in-memory state"| SG_SGS["In-Memory State<br/>107=Acknowledged<br/>108=Available (released)<br/>109=Archived (rejected)"]
        SG_B -->|"Persist to"| SG_T["__share_group_state"]
    end
```

### 4.6 No Rebalancing

Another major difference: share groups **do not rebalance**. Since all consumers can read from all partitions, there is no partition assignment to rebalance when consumers join or leave.

- **Consumer joins**: It simply starts calling `poll()` and receives records. No disruption to other consumers.
- **Consumer leaves**: Its acquired records time out and become Available. Other consumers pick them up. No disruption.
- **No stop-the-world pauses** like in consumer groups during rebalancing.

This makes share groups **much more elastic** -- you can freely scale consumers up and down without any coordination overhead.

---

## 5. Configuration

### 5.1 Consumer-Side Configuration

| Property | Description | Default |
|----------|-------------|---------|
| `group.id` | Share group name (same property as consumer groups) | (required) |
| `group.type` | Must be set to `share` to use share group protocol | `consumer` |
| `share.auto.offset.reset` | Where to start when no share-partition state exists: `earliest` or `latest` | `earliest` |

**Note:** Many traditional consumer configurations do **not** apply to share consumers:
- `enable.auto.commit` -- not applicable (no offset commits)
- `auto.commit.interval.ms` -- not applicable
- `partition.assignment.strategy` -- not applicable (no partition assignment)
- `max.poll.interval.ms` -- not applicable (no poll-based liveness, use heartbeat instead)
- `auto.offset.reset` -- replaced by `share.auto.offset.reset`

### 5.2 Broker-Side Configuration

| Property | Description | Default |
|----------|-------------|---------|
| `share.record.lock.duration.ms` | How long the broker holds an acquisition lock before timing out and returning the record to Available state | `30000` (30 seconds) |
| `share.group.min.record.lock.duration.ms` | Minimum allowed lock duration | `15000` (15 seconds) |
| `share.group.max.record.lock.duration.ms` | Maximum allowed lock duration | `3600000` (1 hour) |
| `share.group.max.delivery.count` | Maximum number of times a record can be delivered before being Archived | `5` |
| `share.group.max.groups` | Maximum number of share groups on the cluster | `10` |
| `share.group.max.size` | Maximum number of consumers in a single share group | `200` |
| `group.share.enable` | Whether share groups are enabled on the broker | `true` (Kafka 4.0+) |

### 5.3 Example Configuration

```properties
# ============================================
# Share Consumer Configuration (client-side)
# ============================================

# Standard Kafka connection
bootstrap.servers=localhost:9092

# Share group identity
group.id=task-workers
group.type=share

# Deserialization
key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
value.deserializer=org.apache.kafka.common.serialization.StringDeserializer

# Start from earliest when no state exists
share.auto.offset.reset=earliest
```

```properties
# ============================================
# Broker Configuration (server-side)
# ============================================

# Enable share groups
group.share.enable=true

# Lock duration: how long a consumer holds a record before timeout
share.record.lock.duration.ms=30000

# Max delivery attempts before archiving
share.group.max.delivery.count=5

# Cluster limits
share.group.max.groups=10
share.group.max.size=200
```

---

## 6. Share Groups vs Consumer Groups vs Queue Systems

### 6.1 Detailed Comparison

| Dimension | Kafka Consumer Group | Kafka Share Group | RabbitMQ | Amazon SQS |
|-----------|---------------------|-------------------|----------|------------|
| **Message Model** | Pub/Sub (partitioned) | Queue (shared) | Queue | Queue |
| **Ordering** | Per-partition ordering guaranteed | No ordering guarantee | No ordering (unless single consumer) | No ordering (unless FIFO) |
| **Scaling** | Limited by partition count | Unlimited consumers | Unlimited consumers | Unlimited consumers |
| **Acknowledgment** | Offset-based (batch) | Per-record | Per-message | Per-message |
| **Redelivery** | Manual (DLT/retry) | Built-in (Release + delivery count) | Built-in (Nack/reject) | Built-in (visibility timeout) |
| **Message Retention** | Time/size based (persisted) | Time/size based (persisted) | Until consumed (ephemeral) | 4 days default (ephemeral) |
| **Consumer Failure** | Rebalance (disruptive) | Lock timeout (seamless) | Requeue (seamless) | Visibility timeout (seamless) |
| **Replay** | Yes (seek to offset) | No (records are acked individually) | No | No |
| **Storage** | Commit log (append-only) | Commit log (append-only) | In-memory + disk | AWS managed |
| **Throughput** | Very high | High (slightly lower due to per-record tracking) | Moderate | Moderate |
| **Exactly-Once** | Supported (transactions) | Not supported (at-least-once only) | Not natively | Not natively (FIFO dedup) |
| **Use With Kafka** | Native | Native | Requires bridge | Requires bridge |

### 6.2 When to Use Which

```mermaid
graph TD
    Start["Need to process Kafka messages"] --> Q1{"Need ordering<br/>guarantees?"}

    Q1 -->|"Yes"| CG["Use Consumer Group"]
    Q1 -->|"No"| Q2{"Need more consumers<br/>than partitions?"}

    Q2 -->|"No"| Q3{"Need per-record<br/>ack/retry?"}
    Q2 -->|"Yes"| SG["Use Share Group"]

    Q3 -->|"No"| CG
    Q3 -->|"Yes"| SG

    CG --> CG_USE["Event streaming, CDC,<br/>log aggregation,<br/>ordered processing"]
    SG --> SG_USE["Task queues, job distribution,<br/>load balancing,<br/>unordered processing"]

    style CG fill:#4CAF50,color:#fff
    style SG fill:#2196F3,color:#fff
```

**Choose Consumer Group when:**
- You need **ordering** within a partition
- You need **exactly-once** semantics
- You want to **replay** messages (seek to a specific offset)
- Your processing is **stateful** (e.g., aggregating events by key)
- Your consumer count is **less than or equal** to partition count

**Choose Share Group when:**
- You need a **work queue** pattern
- You want **more consumers** than partitions
- **Order does not matter**
- You want built-in **per-record retry** and redelivery
- You want **elastic scaling** without rebalancing
- You want to stay within the Kafka ecosystem (no external queue)

### 6.3 Performance Characteristics

```mermaid
graph LR
    subgraph "Consumer Group"
        CG_T["Throughput: ★★★★★"]
        CG_L["Latency: ★★★★★"]
        CG_O["Overhead: ★ (low)"]
        CG_S["Scalability: ★★★"]
    end

    subgraph "Share Group"
        SG_T["Throughput: ★★★★"]
        SG_L["Latency: ★★★★"]
        SG_O["Overhead: ★★★ (moderate)"]
        SG_S["Scalability: ★★★★★"]
    end
```

Share groups have slightly higher broker overhead because:
- Per-record state tracking (vs. single offset per partition)
- Lock management and timeout checking
- More frequent persistence to `__share_group_state`
- More complex fetch logic (filtering Available records, skipping Acquired ones)

However, the throughput difference is generally small for most workloads, and the scalability benefit often outweighs the overhead.

---

## 7. Limitations and Trade-offs

### 7.1 No Ordering Guarantees

This is the most important limitation. In a share group:

- Records from the **same partition** may be delivered to **different consumers** in **any order**
- There is **no guarantee** that record at offset N is processed before offset N+1
- If your processing requires ordering (e.g., "process all events for user X in order"), share groups are **not suitable**

### 7.2 Higher Broker Overhead

Share groups require the broker to track per-record state:

| Aspect | Consumer Group | Share Group |
|--------|---------------|-------------|
| State per partition | 1 offset (8 bytes) | State per in-flight record (variable) |
| State topic writes | On commit (periodic) | On every ack batch (more frequent) |
| Memory usage | Minimal | Proportional to in-flight records |
| CPU usage | Minimal | Lock timeout checking, state transitions |

For high-throughput topics with many share groups, this can add up. Monitor broker memory and CPU when using share groups.

### 7.3 At-Least-Once Only

Share groups support **at-least-once** delivery only:

- A record may be delivered multiple times (if the lock times out before acknowledgment)
- There is no transactional / exactly-once support for share groups
- Your processing must be **idempotent** (producing the same result regardless of how many times the record is processed)

### 7.4 No Replay / Seek

Unlike consumer groups, you cannot:
- `seek()` to a specific offset
- `seekToBeginning()` or `seekToEnd()`
- Replay previously acknowledged records

Once a record is Acknowledged, it is done. If you need replay capability, use a consumer group.

### 7.5 No Manual Partition Assignment

You cannot use `assign(partitions)` with share consumers. The share group protocol manages all partition access. This means you cannot target specific partitions for processing.

### 7.6 Current Status (Kafka 4.0)

As of Kafka 4.0:

- Share groups are available as an **Early Access** feature
- The feature is considered **production-ready for evaluation** but may have minor changes in future releases
- Spring Kafka does **not yet have native `@ShareKafkaListener`** support -- you need to use the raw `KafkaShareConsumer` API
- Monitoring and tooling support (Kafka UI, Confluent Control Center) is still catching up

### 7.7 Limited Ecosystem Support

- **Spring Kafka**: No native annotation-based support yet. Must use raw `KafkaShareConsumer` client.
- **Kafka Connect**: Connectors do not use share groups (they use traditional consumer groups or assign partitions directly).
- **Kafka Streams**: Not compatible with share groups. Streams requires ordering and partition assignment.
- **Schema Registry**: Works fine (serializers/deserializers are independent of the consumer type).

---

## 8. Use Cases

### 8.1 Task / Job Distribution

The primary use case. Distribute independent tasks across a pool of workers.

```mermaid
graph LR
    API["API Server"] -->|"Submit job"| Topic["jobs-topic"]

    subgraph "Share Group: job-workers"
        W1["Worker 1"]
        W2["Worker 2"]
        W3["Worker 3"]
        W4["Worker N"]
    end

    Topic --> W1
    Topic --> W2
    Topic --> W3
    Topic --> W4

    W1 -->|"Result"| Results["results-topic"]
    W2 -->|"Result"| Results
    W3 -->|"Result"| Results
    W4 -->|"Result"| Results
```

**Example:** An e-commerce system submits "generate invoice PDF" tasks to a Kafka topic. A pool of workers picks up tasks via a share group, generates the PDFs, and writes results back.

### 8.2 Load Balancing Expensive Operations

When processing each record is CPU/IO intensive (e.g., image processing, ML inference, API calls to external services), you need many workers but order does not matter.

```
Task: Resize uploaded images

Without share groups (6 partitions, 6 consumers max):
  → Each consumer handles ~16% of images
  → Cannot scale beyond 6 consumers
  → If one consumer is slow, its partition's images queue up

With share groups (6 partitions, 50 consumers):
  → Each consumer picks up the next available image
  → Scale to 50 (or 100, or 500) consumers easily
  → If one consumer is slow, others pick up the slack
  → If one consumer crashes, its images are redelivered
```

### 8.3 Fan-Out Processing Where Order Does Not Matter

Example: Sending notification emails. Each email is independent. You need to send them as fast as possible.

```mermaid
graph TB
    P["Event System"] -->|"User signup, order placed, etc."| Topic["notifications-topic"]

    subgraph "Share Group: email-senders"
        E1["Email Sender 1"]
        E2["Email Sender 2"]
        E3["Email Sender 3"]
        E4["Email Sender N"]
    end

    Topic --> E1
    Topic --> E2
    Topic --> E3
    Topic --> E4

    E1 -->|"Send"| SMTP["SMTP Server"]
    E2 -->|"Send"| SMTP
    E3 -->|"Send"| SMTP
    E4 -->|"Send"| SMTP

    Note1["If email fails → RELEASE<br/>Another sender retries"]
    Note2["If email is malformed → REJECT<br/>Record archived"]
```

### 8.4 Replacing External Work Queue Systems

If you are currently using Kafka + RabbitMQ/SQS for work distribution, share groups let you eliminate the external queue:

```mermaid
graph TB
    subgraph "Before Share Groups (2 systems)"
        K1["Kafka"] --> Bridge["Bridge Consumer"]
        Bridge --> RMQ["RabbitMQ"]
        RMQ --> W1A["Worker 1"]
        RMQ --> W2A["Worker 2"]
        RMQ --> W3A["Worker N"]
    end

    subgraph "After Share Groups (1 system)"
        K2["Kafka"] --> W1B["Worker 1"]
        K2 --> W2B["Worker 2"]
        K2 --> W3B["Worker N"]
    end

    style Bridge fill:#ff9999
    style RMQ fill:#ff9999
```

**Benefits of consolidation:**
- One system to operate and monitor
- No data synchronization issues
- Kafka's durability and retention
- Kafka's existing security, monitoring, and tooling

### 8.5 Microservice Task Queues

Instead of each microservice running its own RabbitMQ or Redis-based task queue, standardize on Kafka share groups:

```mermaid
graph TB
    subgraph "Microservice A"
        PA["Producer"] -->|"Tasks"| TA["service-a-tasks"]
        TA --> WA1["Worker Pod 1"]
        TA --> WA2["Worker Pod 2"]
        TA --> WA3["Worker Pod 3"]
    end

    subgraph "Microservice B"
        PB["Producer"] -->|"Tasks"| TB["service-b-tasks"]
        TB --> WB1["Worker Pod 1"]
        TB --> WB2["Worker Pod 2"]
    end

    subgraph "Microservice C"
        PC["Producer"] -->|"Tasks"| TC["service-c-tasks"]
        TC --> WC1["Worker Pod 1"]
        TC --> WC2["Worker Pod 2"]
        TC --> WC3["Worker Pod 3"]
        TC --> WC4["Worker Pod 4"]
    end

    Note["Each microservice uses its own share group<br/>on its own Kafka topic.<br/>Scale workers independently per service."]
```

---

## Summary

Share Groups (KIP-932) bring **queue semantics** to Kafka:

| What Changed | Old Way | New Way |
|-------------|---------|---------|
| Multiple consumers per partition | Not possible | Share groups allow it |
| Per-record acknowledgment | Not built-in | ACCEPT / REJECT / RELEASE |
| Automatic redelivery | Required DLT/retry topics | Built-in with delivery count |
| Scale beyond partition count | Over-partition or external queue | Just add consumers |
| Rebalancing on scale | Stop-the-world pause | No rebalancing needed |

**Key takeaways:**
1. Share groups are for **work queue** patterns, not ordered event streaming
2. They trade **ordering guarantees** for **elastic scalability** and **per-record reliability**
3. The `KafkaShareConsumer` API is separate from `KafkaConsumer`
4. The broker does the heavy lifting: per-record state, locks, delivery counts
5. Processing must be **idempotent** (at-least-once delivery)

---

## Further Reading

- [KIP-932: Queues for Kafka](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka) -- The full design document
- [Apache Kafka 4.0 Release Notes](https://kafka.apache.org/downloads) -- Official release with share group support
- [Apache Kafka Documentation: Share Groups](https://kafka.apache.org/documentation/#sharegroup) -- Official documentation
- [Kafka 4.0 - What's New](https://www.confluent.io/blog/) -- Confluent blog covering new features
