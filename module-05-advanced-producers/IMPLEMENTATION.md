# Module 05 - Implementation Guide: Advanced Producer Patterns

## Table of Contents
1. [Project Setup](#project-setup)
2. [Transactional Producer Configuration](#transactional-producer-configuration)
3. [Idempotent Producer](#idempotent-producer)
4. [Transactional Producer with executeInTransaction](#transactional-producer-with-executeintransaction)
5. [Sending Messages with Headers](#sending-messages-with-headers)
6. [Retry with Exponential Backoff](#retry-with-exponential-backoff)
7. [REST Controller](#rest-controller)
8. [Performance Benchmarking](#performance-benchmarking)

---

## Project Setup

### Architecture Overview

```mermaid
flowchart TB
    subgraph "Module 05 - Advanced Producers"
        Controller[AdvancedProducerController<br/>REST Endpoints]

        subgraph "Producers"
            IP[IdempotentProducer<br/>Dedup via PID + Seq]
            TP[TransactionalProducer<br/>Atomic multi-partition writes]
            HP[HeaderProducer<br/>Custom metadata headers]
        end

        subgraph "Configuration"
            TPC[TransactionalProducerConfig<br/>KafkaTransactionManager<br/>Transactional KafkaTemplate]
        end

        Controller --> IP
        Controller --> TP
        Controller --> HP
        TPC --> TP
    end

    IP --> K[Kafka Broker]
    TP --> K
    HP --> K
```

### application.yml

The `application.yml` configures two distinct producer profiles:
- **Default producer**: Idempotent but non-transactional, for `IdempotentProducer` and `HeaderProducer`
- **Transactional producer**: Configured via `TransactionalProducerConfig` with `KafkaTransactionManager`

Key settings:
- `enable.idempotence: true` -- enables PID + sequence number deduplication
- `acks: all` -- required by idempotence, waits for all ISR replicas
- `transaction-id-prefix` -- set in Java config for transactional producer only

---

## Transactional Producer Configuration

### TransactionalProducerConfig.java

```mermaid
flowchart LR
    subgraph "Bean Definitions"
        PF[ProducerFactory<br/>transactional.id prefix set]
        KT[KafkaTemplate<br/>Uses transactional factory]
        KTM[KafkaTransactionManager<br/>Spring @Transactional support]
    end

    PF --> KT
    PF --> KTM

    KT -->|"executeInTransaction()"| TXN[Programmatic Transactions]
    KTM -->|"@Transactional"| DTXN[Declarative Transactions]
```

**Why a separate ProducerFactory?**

The default `KafkaTemplate` auto-configured by Spring Boot is non-transactional. Attempting to call `executeInTransaction()` on a non-transactional template throws an exception. We create a separate factory with `setTransactionIdPrefix()` for transactional use.

**KafkaTransactionManager** enables Spring's `@Transactional` annotation to coordinate Kafka transactions. When a method annotated with `@Transactional` completes:
- Success: Kafka transaction is committed
- Exception: Kafka transaction is aborted

---

## Idempotent Producer

### IdempotentProducer.java

The idempotent producer uses the default (non-transactional) `KafkaTemplate`. Idempotency is enabled at the broker protocol level -- no code changes needed beyond configuration.

```mermaid
sequenceDiagram
    participant C as Controller
    participant IP as IdempotentProducer
    participant KT as KafkaTemplate
    participant B as Broker

    C->>IP: send(topic, key, value)
    IP->>KT: send(topic, key, value)
    KT->>B: ProduceRequest(PID, seq, data)

    alt ACK received
        B->>KT: Success
        KT->>IP: CompletableFuture completes
        IP->>IP: Log success with offset
    else ACK lost, retry
        KT->>B: ProduceRequest(PID, seq, data) [retry]
        B->>B: Dedup via PID+seq
        B->>KT: Success (deduped)
    else Permanent failure
        B->>KT: Error
        KT->>IP: CompletableFuture completes exceptionally
        IP->>IP: Log error
    end
```

**Key points in the implementation:**
- Uses `CompletableFuture` callbacks for async result handling
- Logs the partition, offset, and timestamp on success
- Catches both retriable and non-retriable exceptions

---

## Transactional Producer with executeInTransaction

### TransactionalProducer.java

Two patterns for transactional messaging:

### Pattern 1: Programmatic Transactions (`executeInTransaction`)

```java
kafkaTemplate.executeInTransaction(ops -> {
    ops.send("topic-a", key, value1);
    ops.send("topic-b", key, value2);
    return true; // commit
});
// If any send fails or an exception is thrown, the transaction aborts
```

### Pattern 2: Declarative Transactions (`@Transactional`)

```java
@Transactional("kafkaTransactionManager")
public void sendTransactional(String key, String value) {
    kafkaTemplate.send("topic-a", key, value);
    kafkaTemplate.send("topic-b", key, value);
    // Transaction commits when method returns normally
    // Transaction aborts if method throws an exception
}
```

```mermaid
sequenceDiagram
    participant C as Controller
    participant TP as TransactionalProducer
    participant KT as Transactional KafkaTemplate
    participant TC as Transaction Coordinator
    participant B as Broker

    C->>TP: sendAtomically(key, v1, v2)
    TP->>KT: executeInTransaction()
    KT->>TC: beginTransaction()

    KT->>TC: AddPartitionsToTxn(topicA-0)
    KT->>B: send(topicA, key, v1)
    B->>KT: ACK

    KT->>TC: AddPartitionsToTxn(topicB-0)
    KT->>B: send(topicB, key, v2)
    B->>KT: ACK

    alt All sends succeed
        KT->>TC: commitTransaction()
        TC->>B: WriteTxnMarkers(COMMIT)
        TC->>KT: Success
        KT->>TP: Return result
    else Any send fails
        KT->>TC: abortTransaction()
        TC->>B: WriteTxnMarkers(ABORT)
        KT->>TP: Throw exception
    end
```

---

## Sending Messages with Headers

### HeaderProducer.java

Headers allow attaching metadata to messages without modifying the payload.

```mermaid
flowchart LR
    subgraph "ProducerRecord"
        direction TB
        H[Headers]
        K[Key]
        V[Value]

        H --> H1["correlation-id: uuid"]
        H --> H2["source-system: order-svc"]
        H --> H3["content-type: application/json"]
    end

    ProducerRecord --> Serializer
    Serializer --> Broker

    Note1[Headers are NOT serialized<br/>with key/value. They travel<br/>as separate byte arrays.]
```

**Implementation approach:**
- Build a `ProducerRecord` manually with headers
- Use `RecordHeaders` to add custom key-value pairs
- Headers are `byte[]` values -- convert strings with `getBytes(StandardCharsets.UTF_8)`

---

## Retry with Exponential Backoff

### Built-in vs Application-Level Retry

Kafka's built-in retry (`retries` + `retry.backoff.ms`) is **fixed interval**. For exponential backoff, you implement it at the application level.

```mermaid
flowchart TB
    START[Send Message] --> ATTEMPT1{Attempt 1}
    ATTEMPT1 -->|Success| DONE[Done]
    ATTEMPT1 -->|Failure| WAIT1[Wait 100ms]
    WAIT1 --> ATTEMPT2{Attempt 2}
    ATTEMPT2 -->|Success| DONE
    ATTEMPT2 -->|Failure| WAIT2[Wait 200ms]
    WAIT2 --> ATTEMPT3{Attempt 3}
    ATTEMPT3 -->|Success| DONE
    ATTEMPT3 -->|Failure| WAIT3[Wait 400ms]
    WAIT3 --> ATTEMPT4{Attempt 4}
    ATTEMPT4 -->|Success| DONE
    ATTEMPT4 -->|Failure| FAIL[Log Error / DLT]

    style DONE fill:#9f9
    style FAIL fill:#f99
```

The implementation uses:
- `CompletableFuture` for async send results
- Configurable max retries, initial delay, and multiplier
- Jitter to prevent thundering herd

---

## REST Controller

### AdvancedProducerController.java

```mermaid
flowchart LR
    subgraph "REST Endpoints"
        E1["POST /api/produce/idempotent"]
        E2["POST /api/produce/transactional"]
        E3["POST /api/produce/with-headers"]
    end

    E1 --> IP[IdempotentProducer]
    E2 --> TP[TransactionalProducer]
    E3 --> HP[HeaderProducer]
```

Each endpoint accepts a JSON body and delegates to the appropriate producer.

---

## Performance Benchmarking

### Key Metrics to Measure

1. **Throughput**: Messages per second
2. **Latency**: Time from `send()` to callback completion (p50, p95, p99)
3. **Batch efficiency**: Average records per request

### Tuning Experiments

| Experiment | Change | Expected Effect |
|---|---|---|
| Baseline | Default settings | Moderate throughput, low latency |
| Increase `linger.ms` to 50 | More batching | Higher throughput, +50ms latency |
| Increase `batch.size` to 128KB | Larger batches | Higher throughput |
| Enable `compression.type=lz4` | Compress batches | Lower network I/O, slight CPU increase |
| Set `acks=1` | No ISR wait | Lower latency, risk of data loss |
| Combine all | All optimizations | Maximum throughput |

### Benchmarking with kafka-producer-perf-test

```bash
kafka-producer-perf-test \
  --topic perf-test \
  --num-records 1000000 \
  --record-size 1024 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=localhost:9092 \
    linger.ms=50 \
    batch.size=131072 \
    compression.type=lz4
```

This sends 1 million 1KB messages as fast as possible and reports throughput and latency percentiles.
