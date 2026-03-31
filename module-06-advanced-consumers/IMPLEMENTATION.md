# Module 06 - Implementation Guide: Advanced Consumer Patterns

## Table of Contents
1. [Project Setup](#project-setup)
2. [Retry and DLT Configuration](#retry-and-dlt-configuration)
3. [RetryableTopic Consumer](#retryabletopic-consumer)
4. [Seek Consumer](#seek-consumer)
5. [Manual Assignment Consumer](#manual-assignment-consumer)
6. [Custom Error Handler](#custom-error-handler)
7. [REST Controller](#rest-controller)

---

## Project Setup

### Architecture Overview

```mermaid
flowchart TB
    subgraph "Module 06 - Advanced Consumers"
        Controller[AdvancedConsumerController<br/>REST Endpoints]

        subgraph "Consumers"
            RC[RetryableConsumer<br/>@RetryableTopic + @DltHandler]
            SC[SeekConsumer<br/>ConsumerSeekAware<br/>Seek by offset/timestamp]
            MAC[ManualAssignmentConsumer<br/>assign() instead of subscribe()]
        end

        subgraph "Configuration"
            RCfg[RetryConfig<br/>Error handler + DLT config]
            CEH[CustomErrorHandler<br/>CommonErrorHandler impl]
        end

        Controller -->|"trigger seek"| SC
        Controller -->|"start/stop"| MAC
        RCfg --> RC
        CEH --> RCfg
    end

    K[Kafka Broker] --> RC
    K --> SC
    K --> MAC
    RC -->|"retry failures"| RT[Retry Topics<br/>orders-retry-0, retry-1, retry-2]
    RC -->|"exhausted retries"| DLT[orders-dlt]
```

### application.yml

The configuration sets up:
- Consumer group with `read_committed` isolation for transactional message support
- Manual offset commit (no auto-commit) for precise control
- Error handling and retry topic configuration
- Separate listener containers for different consumer patterns

---

## Retry and DLT Configuration

### RetryConfig.java

```mermaid
flowchart TB
    subgraph "Error Handling Chain"
        ERR[Exception Thrown in Listener]
        ERR --> CEH[CustomErrorHandler<br/>CommonErrorHandler]
        CEH -->|"Retriable?"| RETRY{Retry?}
        RETRY -->|"Yes, attempts left"| BACKOFF[Backoff Wait]
        BACKOFF --> REDELIVER[Redeliver Record]
        RETRY -->|"No, exhausted"| DLT_PUB[DeadLetterPublishingRecoverer]
        DLT_PUB --> DLT[Dead Letter Topic<br/>original-topic.DLT]

        RETRY -->|"Non-retriable"| DLT_PUB
    end
```

The configuration creates:
1. **DefaultErrorHandler**: Spring Kafka's recommended error handler that supports:
   - Fixed or exponential backoff between retries
   - Configurable retry count
   - Classification of retriable vs non-retriable exceptions
   - Dead letter publishing after retry exhaustion

2. **DeadLetterPublishingRecoverer**: Routes failed messages to `<topic>.DLT` with error metadata headers.

3. **KafkaTemplate for DLT**: A simple producer template used by the recoverer to publish to DLT topics.

---

## RetryableTopic Consumer

### RetryableConsumer.java

```mermaid
flowchart LR
    subgraph "Automatic Retry Topology"
        direction TB
        MAIN[retryable-orders] -->|"consume"| L1["@KafkaListener<br/>consume()"]
        L1 -->|"failure"| R0[retryable-orders-retry-0<br/>1s delay]
        R0 -->|"failure"| R1[retryable-orders-retry-1<br/>2s delay]
        R1 -->|"failure"| R2[retryable-orders-retry-2<br/>4s delay]
        R2 -->|"failure"| DLT[retryable-orders-dlt]
        DLT -->|"consume"| DH["@DltHandler<br/>handleDlt()"]
    end

    L1 -->|"success"| OK1[Committed]
    R0 -->|"success"| OK2[Committed]
    R1 -->|"success"| OK3[Committed]
    R2 -->|"success"| OK4[Committed]

    style DLT fill:#f99
    style OK1 fill:#9f9
    style OK2 fill:#9f9
    style OK3 fill:#9f9
    style OK4 fill:#9f9
```

**How @RetryableTopic works:**

1. Spring Kafka automatically creates retry topics and the DLT at application startup
2. When the listener throws an exception, the message is published to the first retry topic
3. Each retry topic has a consumer that waits (via delayed consumption) before attempting reprocessing
4. After all retry attempts are exhausted, the message goes to the DLT
5. The `@DltHandler` method processes DLT messages (logging, alerting, etc.)

**Key configuration options:**
- `attempts`: Total attempts including the first try (4 = 1 original + 3 retries)
- `backoff`: Controls delay between retries with optional multiplier
- `dltStrategy`: What to do if DLT publishing itself fails
- `autoCreateTopics`: Whether to auto-create retry/DLT topics (default: true)
- `include`/`exclude`: Which exceptions should trigger retry vs go straight to DLT

---

## Seek Consumer

### SeekConsumer.java

```mermaid
sequenceDiagram
    participant CTRL as Controller
    participant SC as SeekConsumer
    participant CB as ConsumerSeekCallback
    participant K as Kafka

    Note over SC: Implements ConsumerSeekAware

    SC->>CB: registerSeekCallback(callback)
    Note over SC: Store callback for later use

    K->>SC: onPartitionsAssigned(assignments)
    Note over SC: Can seek to beginning/end here

    CTRL->>SC: seekToBeginning("topic", 0)
    SC->>CB: seekToBeginning("topic", 0)
    Note over K: Next poll() returns from offset 0

    CTRL->>SC: seekToOffset("topic", 0, 500)
    SC->>CB: seek("topic", 0, 500)
    Note over K: Next poll() returns from offset 500

    CTRL->>SC: seekToTimestamp("topic", 0, 1679000000000)
    SC->>CB: seekToTimestamp("topic", 0, 1679000000000)
    Note over K: Next poll() returns from offset at that timestamp
```

**Implementation details:**

1. The consumer implements `ConsumerSeekAware` to receive a `ConsumerSeekCallback`
2. The callback is stored and used later when REST endpoints trigger seek operations
3. `seekToTimestamp` uses Kafka's time index to find the offset for a given timestamp
4. After any seek, the next `poll()` call returns records starting from the new position
5. **Important**: Seek operations affect only the local consumer position. They do NOT change committed offsets. The consumer must commit the new position explicitly if desired.

---

## Manual Assignment Consumer

### ManualAssignmentConsumer.java

```mermaid
flowchart TB
    subgraph "Manual Assignment vs Subscribe"
        direction LR
        subgraph "subscribe() - Automatic"
            S1[Consumer] -->|"subscribe('orders')"| GC[Group Coordinator]
            GC -->|"Assign P0, P1"| S1
            S2[Consumer] -->|"subscribe('orders')"| GC
            GC -->|"Assign P2, P3"| S2
            GC -->|"Rebalance on join/leave"| S1
            GC -->|"Rebalance on join/leave"| S2
        end

        subgraph "assign() - Manual"
            M1[Consumer] -->|"assign([P0, P1])"| K1[Kafka]
            M2[Consumer] -->|"assign([P2, P3])"| K2[Kafka]
            Note1[No group coordinator<br/>No rebalancing<br/>No automatic failover]
        end
    end
```

**Implementation approach:**

Instead of `@KafkaListener` (which uses `subscribe()`), the manual assignment consumer:
1. Creates a `KafkaConsumer` directly using `ConsumerFactory`
2. Calls `assign()` with specific `TopicPartition` objects
3. Optionally seeks to a specific offset
4. Runs its own poll loop in a separate thread
5. Can be started/stopped via REST endpoints

**When to use:**
- You need exact control over which partitions each instance consumes
- You want to avoid rebalancing entirely
- You are building a replay/recovery tool
- You need a standby consumer that reads all partitions for caching

---

## Custom Error Handler

### CustomErrorHandler.java

```mermaid
flowchart TB
    EX[Exception in Listener] --> CEH[CustomErrorHandler]
    CEH --> CLASSIFY{Classify Exception}

    CLASSIFY -->|"Deserialization Error"| SKIP[Skip Record<br/>Log + DLT]
    CLASSIFY -->|"Authorization Error"| FATAL[Stop Container<br/>Alert Ops]
    CLASSIFY -->|"Transient Error"| RETRY[Retry with Backoff]
    CLASSIFY -->|"Unknown Error"| DEFAULT[Default Handling<br/>Retry then DLT]

    RETRY -->|"Exhausted"| DLT[Dead Letter Topic]
    SKIP --> DLT

    style FATAL fill:#f99
    style DLT fill:#ff9
```

The custom error handler extends `DefaultErrorHandler` and adds:
1. **Exception classification**: Different handling for different error types
2. **Metrics**: Count errors by type for monitoring
3. **Logging**: Structured logging with record metadata
4. **Non-retriable exceptions**: Certain exceptions skip retry and go straight to DLT

---

## REST Controller

### AdvancedConsumerController.java

```mermaid
flowchart LR
    subgraph "REST Endpoints"
        E1["POST /api/consumer/seek/beginning"]
        E2["POST /api/consumer/seek/end"]
        E3["POST /api/consumer/seek/offset"]
        E4["POST /api/consumer/seek/timestamp"]
        E5["POST /api/consumer/manual/start"]
        E6["POST /api/consumer/manual/stop"]
        E7["GET /api/consumer/status"]
    end

    E1 --> SC[SeekConsumer]
    E2 --> SC
    E3 --> SC
    E4 --> SC
    E5 --> MAC[ManualAssignmentConsumer]
    E6 --> MAC
    E7 --> STATUS[Container Status]
```

The controller provides operational endpoints for:
- Triggering seek operations on running consumers
- Starting/stopping manual assignment consumers
- Querying consumer and container status
