# Module 05 - Advanced Producer Patterns

## Table of Contents
1. [Idempotent Producers in Depth](#idempotent-producers-in-depth)
2. [Transactional Producers](#transactional-producers)
3. [Exactly-Once Semantics (EOS)](#exactly-once-semantics-eos)
4. [Producer Performance Tuning](#producer-performance-tuning)
5. [Handling Producer Failures and Retries](#handling-producer-failures-and-retries)
6. [Ordering Guarantees](#ordering-guarantees)
7. [Header Usage in Messages](#header-usage-in-messages)
8. [Producer Metrics to Monitor](#producer-metrics-to-monitor)

---

## Idempotent Producers in Depth

### The Problem: Duplicate Messages

In a distributed system, a producer may send a message to the broker, the broker writes it, but the acknowledgment is lost due to a network failure. The producer retries, and now the message exists **twice** in the partition log. This is the classic **at-least-once** delivery problem.

### How Idempotency Solves It

When you enable idempotency (`enable.idempotence=true`), Kafka assigns each producer instance a **Producer ID (PID)** and tracks a **sequence number** for every `<PID, TopicPartition>` pair. The broker uses these to detect and discard duplicates.

### The Mechanics

1. **Producer Initialization**: On startup, the producer contacts the broker to obtain a unique PID. This PID is ephemeral -- it changes if the producer restarts.
2. **Sequence Numbers**: For each `<PID, TopicPartition>`, the producer maintains a monotonically increasing sequence number starting at 0.
3. **Broker-Side Deduplication**: The broker maintains the last 5 sequence numbers per `<PID, TopicPartition>`. When a message arrives:
   - If `seq == expected_seq`: Accept and increment.
   - If `seq < expected_seq`: Duplicate detected, discard silently (return success to producer).
   - If `seq > expected_seq`: Out-of-order, return `OutOfOrderSequenceException`.

### Idempotent Producer Flow

```mermaid
sequenceDiagram
    participant P as Producer (PID=42)
    participant B as Broker (Leader)

    Note over P: Batch with seq=5
    P->>B: ProduceRequest(PID=42, seq=5, data)
    B->>B: Check: expected_seq=5, received=5 ✓
    B->>B: Write to log, update expected_seq=6
    B--xP: ACK lost (network failure)

    Note over P: Timeout → Retry same batch
    P->>B: ProduceRequest(PID=42, seq=5, data)
    B->>B: Check: expected_seq=6, received=5
    B->>B: Duplicate detected → discard
    B->>P: Success (idempotent dedup)

    Note over P: Next batch with seq=6
    P->>B: ProduceRequest(PID=42, seq=6, data)
    B->>B: Check: expected_seq=6, received=6 ✓
    B->>P: Success
```

### Configuration Requirements

When `enable.idempotence=true`:
- `acks` is forced to `all`
- `retries` is set to `Integer.MAX_VALUE`
- `max.in.flight.requests.per.connection` must be <= 5

These constraints ensure that the broker can reliably track sequence numbers and that the producer retries correctly.

### Limitations

- PID is **ephemeral**: if the producer restarts, it gets a new PID. Cross-session deduplication requires **transactional producers**.
- Idempotency is per-partition. It does not guarantee atomicity across multiple partitions.

---

## Transactional Producers

### Why Transactions?

Idempotent producers prevent duplicates within a single session, but they cannot:
- Atomically write to **multiple partitions**
- Survive producer **restarts** (PID changes)
- Coordinate with **consumer offset commits** (read-process-write patterns)

Transactional producers solve all three.

### The Transaction Coordinator

Each transactional producer is assigned a **Transaction Coordinator** -- a specific broker responsible for managing that producer's transactions. The coordinator is determined by hashing the `transactional.id` to a partition of the `__transaction_state` internal topic.

### The `__transaction_state` Topic

This is an internal compacted topic (default 50 partitions) that stores the state of every transaction. Each entry is keyed by `transactional.id` and records:
- The current PID and epoch
- The set of partitions involved in the transaction
- The transaction status: `Ongoing`, `PrepareCommit`, `PrepareAbort`, `CompleteCommit`, `CompleteAbort`

### Transaction Lifecycle

```mermaid
sequenceDiagram
    participant P as Producer
    participant TC as Transaction Coordinator
    participant B1 as Broker (Partition A)
    participant B2 as Broker (Partition B)

    Note over P: initTransactions()
    P->>TC: InitProducerId(txn.id="order-producer")
    TC->>TC: Fence old producer with same txn.id
    TC->>P: PID=42, epoch=1

    Note over P: beginTransaction()
    P->>P: Local state → IN_TRANSACTION

    Note over P: send() to partition A
    P->>TC: AddPartitionsToTxn(PID=42, epoch=1, [topicA-0])
    TC->>TC: Write to __transaction_state
    P->>B1: ProduceRequest(PID=42, epoch=1, data)
    B1->>P: ACK

    Note over P: send() to partition B
    P->>TC: AddPartitionsToTxn(PID=42, epoch=1, [topicB-0])
    TC->>TC: Write to __transaction_state
    P->>B2: ProduceRequest(PID=42, epoch=1, data)
    B2->>P: ACK

    Note over P: commitTransaction()
    P->>TC: EndTxn(COMMIT)
    TC->>TC: Write PrepareCommit to __transaction_state
    TC->>B1: WriteTxnMarkers(COMMIT) for topicA-0
    TC->>B2: WriteTxnMarkers(COMMIT) for topicB-0
    B1->>TC: ACK
    B2->>TC: ACK
    TC->>TC: Write CompleteCommit to __transaction_state
    TC->>P: Success
```

### Isolation Levels (Consumer Side)

Transactional messages are only useful if consumers respect them:

| Isolation Level | Behavior |
|---|---|
| `read_uncommitted` (default) | Consumer sees all messages, including those in open/aborted transactions |
| `read_committed` | Consumer only sees messages from committed transactions. The **Last Stable Offset (LSO)** determines the high-water mark for consumption. |

### Fencing Zombie Producers

When a producer with the same `transactional.id` starts, the Transaction Coordinator:
1. Increments the **epoch** for that `transactional.id`
2. Aborts any pending transactions from the old producer
3. Old producer (zombie) receives `ProducerFencedException` on next operation

This prevents split-brain scenarios where two producers with the same identity are active.

---

## Exactly-Once Semantics (EOS)

### What EOS Really Means

EOS in Kafka means: for a consume-transform-produce pipeline, each input record results in exactly one output record and one offset commit, even in the face of failures.

It does NOT mean end-to-end exactly once with external systems (databases, APIs). It is scoped to Kafka-to-Kafka processing.

### The Three Pillars of EOS

1. **Idempotent Producer**: Prevents duplicates within a session
2. **Transactional Producer**: Atomic writes across partitions + offset commits
3. **Consumer with `read_committed`**: Only sees committed data

### EOS Architecture

```mermaid
flowchart TB
    subgraph "Exactly-Once Processing Pipeline"
        direction TB

        subgraph "Input"
            IT[Input Topic<br/>Partition 0..N]
        end

        subgraph "Processing Application"
            C[Consumer<br/>isolation.level=read_committed<br/>group.id=my-group]
            P[Transactional Producer<br/>transactional.id=my-app<br/>enable.idempotence=true]

            C -->|"1. Poll records"| PROC[Process / Transform]
            PROC -->|"2. Produce results"| P
        end

        subgraph "Atomic Transaction"
            direction LR
            OT[Output Topic<br/>Partition 0..M]
            OCT[__consumer_offsets<br/>Offset Commit]
        end

        IT -->|"Consume"| C
        P -->|"3a. Write output"| OT
        P -->|"3b. Commit offsets<br/>sendOffsetsToTransaction()"| OCT
    end

    style PROC fill:#f9f,stroke:#333,stroke-width:2px
```

### The Key Insight: `sendOffsetsToTransaction()`

The magic of EOS is that the consumer's offset commit is included in the same transaction as the output messages. This means:
- If the transaction commits: output is written AND offsets are committed atomically
- If the transaction aborts: output is discarded AND offsets are NOT committed, so the consumer re-reads the same input on restart

### EOS Configuration Summary

| Component | Configuration |
|---|---|
| Producer | `enable.idempotence=true`, `transactional.id=<unique-id>`, `acks=all` |
| Consumer | `isolation.level=read_committed`, `enable.auto.commit=false` |
| Processing | Use `sendOffsetsToTransaction()` within the transaction |

---

## Producer Performance Tuning

### Batching and Compression

Kafka producers batch messages before sending. Larger batches improve throughput via:
- Fewer network round trips
- Better compression ratios
- Reduced broker-side overhead

Key parameters:

| Parameter | Default | Description |
|---|---|---|
| `batch.size` | 16384 (16 KB) | Maximum size of a batch in bytes. Batches are per-partition. |
| `linger.ms` | 0 | Time to wait for more records before sending a batch. 0 = send immediately. |
| `compression.type` | none | `gzip`, `snappy`, `lz4`, or `zstd`. Applied per batch. |
| `buffer.memory` | 33554432 (32 MB) | Total memory for buffering unsent records. |

### The `linger.ms` Optimization

```mermaid
flowchart LR
    subgraph "linger.ms = 0 (default)"
        direction TB
        M1A[Msg 1] --> B1A[Batch 1<br/>1 message]
        M2A[Msg 2] --> B2A[Batch 2<br/>1 message]
        M3A[Msg 3] --> B3A[Batch 3<br/>1 message]
        B1A --> N1A[Network Call 1]
        B2A --> N2A[Network Call 2]
        B3A --> N3A[Network Call 3]
    end

    subgraph "linger.ms = 20"
        direction TB
        M1B[Msg 1] --> B1B[Batch 1<br/>3 messages]
        M2B[Msg 2] --> B1B
        M3B[Msg 3] --> B1B
        B1B --> N1B[Network Call 1]
    end
```

**Trade-off**: Higher `linger.ms` increases latency for individual messages but dramatically improves throughput.

### Compression Comparison

| Algorithm | Compression Ratio | CPU Cost | Speed |
|---|---|---|---|
| `gzip` | Best | Highest | Slowest |
| `snappy` | Good | Low | Fast |
| `lz4` | Good | Low | Fastest |
| `zstd` | Best | Medium | Fast |

**Recommendation**: Use `lz4` for low-latency workloads, `zstd` for high-throughput workloads where CPU is not a bottleneck.

### Throughput vs Latency Profiles

**High Throughput Profile:**
```properties
batch.size=131072
linger.ms=50
compression.type=zstd
buffer.memory=67108864
```

**Low Latency Profile:**
```properties
batch.size=16384
linger.ms=0
compression.type=lz4
acks=1
```

---

## Handling Producer Failures and Retries

### Retriable vs Non-Retriable Errors

**Retriable errors** (transient):
- `NotLeaderOrFollowerException` -- leader has moved
- `NotEnoughReplicasException` -- ISR too small temporarily
- `TimeoutException` -- broker did not respond in time
- `NetworkException` -- connection dropped

**Non-retriable errors** (permanent):
- `SerializationException` -- bad data
- `RecordTooLargeException` -- message exceeds `max.request.size`
- `AuthorizationException` -- ACL failure
- `InvalidTopicException` -- topic does not exist and auto-create is off

### Retry Configuration

| Parameter | Default | Description |
|---|---|---|
| `retries` | 2147483647 | Number of retries (effectively infinite with idempotence) |
| `retry.backoff.ms` | 100 | Wait between retries |
| `delivery.timeout.ms` | 120000 (2 min) | Total time from `send()` to success or permanent failure |
| `request.timeout.ms` | 30000 (30 sec) | Time to wait for a response from the broker |

### The Delivery Timeout Model

```
|<------------ delivery.timeout.ms (120s) ------------>|
|                                                       |
send() -> [attempt 1] -> [backoff] -> [attempt 2] -> [backoff] -> ... -> FAIL
           request.       retry.       request.       retry.
           timeout.ms     backoff.ms   timeout.ms     backoff.ms
```

The producer will keep retrying until `delivery.timeout.ms` is exhausted, regardless of the `retries` count.

---

## Ordering Guarantees

### The `max.in.flight.requests.per.connection` Problem

This setting controls how many unacknowledged requests a producer can have per broker connection. Setting it > 1 enables **pipelining** (better throughput) but risks **reordering**:

```
Without idempotence, max.in.flight=2:
  Request 1 (seq=1) → FAIL (retriable)
  Request 2 (seq=2) → SUCCESS
  Request 1 (retry)  → SUCCESS

  Log order: seq=2, seq=1 → OUT OF ORDER!
```

### How Idempotency Fixes Ordering (up to 5 in-flight)

With `enable.idempotence=true` and `max.in.flight.requests.per.connection <= 5`, the broker uses sequence numbers to **reorder** messages correctly:

```
With idempotence, max.in.flight=5:
  Request 1 (seq=1) → FAIL (retriable)
  Request 2 (seq=2) → Broker buffers (seq=1 not yet received)
  Request 1 (retry)  → Broker accepts seq=1, then seq=2

  Log order: seq=1, seq=2 → CORRECT ORDER!
```

The broker can buffer up to 5 out-of-order batches and reorder them using sequence numbers.

### Recommendation

- Always enable idempotence (default since Kafka 3.0)
- Keep `max.in.flight.requests.per.connection` at 5 (default) for best throughput with ordering
- Only set it to 1 if you have extreme ordering requirements and cannot use idempotency

---

## Header Usage in Messages

### What Are Kafka Headers?

Headers are key-value metadata pairs attached to a Kafka record. They are NOT used for routing or partitioning but are useful for:

- **Tracing**: Correlation IDs, trace IDs, span IDs
- **Metadata**: Source system, schema version, content type
- **Routing hints**: Consumer-side filtering without deserializing the value
- **Audit**: Timestamp of origin, user ID, request ID

### Header Characteristics

- Keys are `String`, values are `byte[]`
- Multiple headers can share the same key
- Headers are NOT included in key/value serialization
- Headers are preserved through compaction
- Very low overhead (no indexing, no broker-side processing)

### Common Header Patterns

| Header Key | Purpose | Example Value |
|---|---|---|
| `correlation-id` | Request tracing | `uuid-1234-5678` |
| `source-system` | Origin identification | `order-service` |
| `content-type` | Payload format | `application/json` |
| `schema-version` | Schema evolution | `v2` |
| `retry-count` | Retry tracking | `3` |
| `original-topic` | DLT provenance | `orders` |

---

## Producer Metrics to Monitor

### Critical Metrics

| Metric | What It Tells You | Alert Threshold |
|---|---|---|
| `record-send-rate` | Messages sent per second | Sudden drop |
| `record-error-rate` | Failed sends per second | Any non-zero sustained |
| `request-latency-avg` | Average time for broker response | > 100ms |
| `request-latency-max` | Worst-case broker response time | > 1000ms |
| `batch-size-avg` | Average batch size in bytes | Too small = inefficient |
| `records-per-request-avg` | Records per batch | Low value = poor batching |
| `buffer-available-bytes` | Free buffer memory | < 20% of total |
| `waiting-threads` | Threads blocked on full buffer | > 0 sustained |
| `record-queue-time-avg` | Time a record waits in buffer | > 500ms |

### Throughput vs Latency Indicators

- **High `record-queue-time-avg`** + **Low `buffer-available-bytes`**: Producer is overwhelmed. Increase `buffer.memory` or reduce send rate.
- **Low `records-per-request-avg`** + **High `request-latency-avg`**: Batching is inefficient. Increase `linger.ms` or `batch.size`.
- **High `record-error-rate`**: Check broker logs, network, ACLs, and topic configuration.

### Accessing Metrics in Java

```java
// Get producer metrics
Map<MetricName, ? extends Metric> metrics = kafkaTemplate.metrics();
metrics.forEach((name, metric) -> {
    if (name.group().equals("producer-metrics")) {
        log.info("Metric: {} = {}", name.name(), metric.metricValue());
    }
});
```

---

## Summary

| Feature | Scope | Survives Restart? | Multi-Partition? |
|---|---|---|---|
| Idempotent Producer | Single partition, single session | No (PID changes) | No |
| Transactional Producer | Multiple partitions, cross-session | Yes (transactional.id) | Yes |
| EOS (consume-transform-produce) | Full pipeline | Yes | Yes |

The progression is: **At-most-once** (fire and forget) -> **At-least-once** (acks + retries) -> **Idempotent** (dedup within session) -> **Transactional** (atomic multi-partition) -> **EOS** (consume-process-produce atomically).
