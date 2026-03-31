# Module 03 - Implementation Guide

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Spring Boot @KafkaListener Deep Dive](#2-spring-boot-kafkalistener-deep-dive)
3. [ConsumerFactory & Container Factory Configuration](#3-consumerfactory--container-factory-configuration)
4. [Listener Types](#4-listener-types)
5. [Manual Offset Commit Implementation](#5-manual-offset-commit-implementation)
6. [Consumer Group Configuration](#6-consumer-group-configuration)
7. [Error Handling](#7-error-handling)
8. [Retry Configuration](#8-retry-configuration)
9. [Dead Letter Topic (DLT) Setup](#9-dead-letter-topic-dlt-setup)
10. [Concurrency Configuration](#10-concurrency-configuration)
11. [Pause/Resume Consumers](#11-pauseresume-consumers)
12. [Running the Module](#12-running-the-module)

---

## 1. Architecture Overview

```mermaid
graph TB
    subgraph "Module 03 - Spring Boot Application"
        Controller["ConsumerController<br/>(REST API)"]
        KT["KafkaTemplate<br/>(Test Producer)"]

        subgraph "Consumer Beans"
            BC["BasicConsumer<br/>@KafkaListener"]
            MC["ManualOffsetConsumer<br/>Manual Ack"]
            BAC["BatchConsumer<br/>Batch Processing"]
            CGD["ConsumerGroupDemo<br/>Group A & B"]
        end

        subgraph "Configuration"
            KCC["KafkaConsumerConfig<br/>3 Factories"]
            EHC["ErrorHandlingConfig<br/>DLT + Retry"]
            CRL["CustomRebalanceListener<br/>Rebalance Hooks"]
        end
    end

    subgraph "Kafka Cluster"
        T1["module03-basic-topic<br/>(3 partitions)"]
        T2["module03-batch-topic<br/>(3 partitions)"]
        T3["module03-manual-topic<br/>(3 partitions)"]
        T4["module03-group-demo-topic<br/>(6 partitions)"]
        DLT["*.DLT<br/>(Dead Letter Topics)"]
        CO["__consumer_offsets<br/>(Internal)"]
    end

    Controller --> KT
    KT --> T1 & T2 & T3 & T4

    T1 --> BC
    T2 --> BAC
    T3 --> MC
    T4 --> CGD

    EHC -.->|"Failed records"| DLT
    BC & MC & BAC & CGD -.->|"Commit offsets"| CO

    KCC --> BC & MC & BAC & CGD
```

---

## 2. Spring Boot @KafkaListener Deep Dive

`@KafkaListener` is the primary annotation for consuming Kafka messages in Spring Boot.

### How It Works Internally

```mermaid
flowchart TD
    A["@KafkaListener annotation<br/>detected at startup"] --> B["KafkaListenerAnnotationBeanPostProcessor<br/>scans for annotated methods"]
    B --> C["Creates MethodKafkaListenerEndpoint<br/>for each annotated method"]
    C --> D["KafkaListenerEndpointRegistry<br/>registers the endpoint"]
    D --> E["ConcurrentKafkaListenerContainerFactory<br/>creates the container"]
    E --> F["ConcurrentMessageListenerContainer<br/>wraps N child containers"]
    F --> G["KafkaMessageListenerContainer (x concurrency)<br/>each runs a Consumer in its own thread"]
    G --> H["Consumer.poll() loop<br/>fetches and routes records to your method"]
```

### Annotation Attributes

| Attribute | Purpose | Example |
|-----------|---------|---------|
| `topics` | Topics to subscribe to | `topics = "my-topic"` |
| `groupId` | Consumer group ID | `groupId = "my-group"` |
| `containerFactory` | Which factory to use | `containerFactory = "batchKafkaListenerContainerFactory"` |
| `concurrency` | Override factory concurrency | `concurrency = "3"` |
| `id` | Unique container ID (for pause/resume) | `id = "my-listener"` |
| `topicPartitions` | Assign specific partitions | `@TopicPartition(topic="t", partitions={"0","1"})` |
| `properties` | Override consumer properties | `properties = {"max.poll.records=10"}` |
| `autoStartup` | Start automatically? | `autoStartup = "false"` |

### Method Parameter Injection

Spring resolves method parameters by type:

| Parameter Type | What You Get |
|---------------|-------------|
| `String` / `@Payload String` | The deserialized value |
| `ConsumerRecord<K,V>` | Full record with metadata |
| `Acknowledgment` | Manual ack control |
| `@Header(KafkaHeaders.*)` | Individual header values |
| `Consumer<K,V>` | The raw Kafka Consumer (advanced) |
| `List<ConsumerRecord<K,V>>` | Batch of records (batch mode) |

---

## 3. ConsumerFactory & Container Factory Configuration

This module defines three factory configurations in `KafkaConsumerConfig.java`:

```mermaid
graph LR
    subgraph "Factory 1: Default"
        DF["defaultConsumerFactory"]
        DCF["defaultKafkaListenerContainerFactory"]
        DF --> DCF
        DCF --- DA["Auto-commit: OFF<br/>Ack mode: MANUAL_IMMEDIATE<br/>Concurrency: 3<br/>Batch: false"]
    end

    subgraph "Factory 2: Batch"
        BF["batchConsumerFactory"]
        BCF["batchKafkaListenerContainerFactory"]
        BF --> BCF
        BCF --- BA["Auto-commit: OFF<br/>Ack mode: BATCH<br/>Concurrency: 3<br/>Batch: true<br/>max.poll.records: 500"]
    end

    subgraph "Factory 3: Manual"
        MF["manualConsumerFactory"]
        MCF["manualKafkaListenerContainerFactory"]
        MF --> MCF
        MCF --- MA["Auto-commit: OFF<br/>Ack mode: MANUAL<br/>Concurrency: 1<br/>Batch: false<br/>max.poll.records: 10"]
    end
```

### Why Multiple Factories?

Different consumers need different trade-offs:

| Factory | Use Case | Trade-off |
|---------|----------|-----------|
| Default | General purpose | Balanced throughput and safety |
| Batch | High-throughput processing | Higher throughput, all-or-nothing batch |
| Manual | Critical processing | Maximum control, lower throughput |

---

## 4. Listener Types

### Record Listener (Default)

Processes one record at a time. See `BasicConsumer.java`.

```java
@KafkaListener(topics = "topic", containerFactory = "defaultKafkaListenerContainerFactory")
public void listen(ConsumerRecord<String, String> record, Acknowledgment ack) {
    process(record);
    ack.acknowledge();
}
```

### Batch Listener

Processes all records from a single `poll()`. See `BatchConsumer.java`.

```java
@KafkaListener(topics = "topic", containerFactory = "batchKafkaListenerContainerFactory")
public void listen(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
    records.forEach(this::process);
    ack.acknowledge();  // commits all offsets in the batch
}
```

### Manual Acknowledgment Listener

Full control over when offsets are committed. See `ManualOffsetConsumer.java`.

```java
@KafkaListener(topics = "topic", containerFactory = "manualKafkaListenerContainerFactory")
public void listen(ConsumerRecord<String, String> record, Acknowledgment ack) {
    try {
        process(record);
        ack.acknowledge();       // commit on success
    } catch (Exception e) {
        ack.nack(Duration.ofSeconds(5));  // retry after 5s
    }
}
```

---

## 5. Manual Offset Commit Implementation

```mermaid
flowchart TD
    A[poll returns records] --> B[Process record]
    B --> C{Processing successful?}
    C -->|Yes| D["ack.acknowledge()<br/>Offset committed"]
    C -->|No| E{Retry?}
    E -->|Yes| F["ack.nack(duration)<br/>Consumer pauses, then retries"]
    E -->|No| G["Send to DLT<br/>Skip record"]
    D --> H[Next record]
    F --> B
    G --> H
```

### Ack Modes Comparison

| Ack Mode | When Offset Committed | Use Case |
|----------|----------------------|----------|
| `RECORD` | After each record processed | Simple per-record guarantee |
| `BATCH` | After all records in poll() processed | Batch processing |
| `MANUAL` | When `ack.acknowledge()` called (on next poll) | Full control, delayed commit |
| `MANUAL_IMMEDIATE` | When `ack.acknowledge()` called (immediately) | Full control, instant commit |
| `TIME` | At fixed intervals | Periodic commit |
| `COUNT` | After N records processed | Count-based commit |

---

## 6. Consumer Group Configuration

See `ConsumerGroupDemo.java` for a working example of multiple groups.

```mermaid
graph TB
    subgraph "Topic: module03-group-demo-topic (6 partitions)"
        P0[P0] & P1[P1] & P2[P2] & P3[P3] & P4[P4] & P5[P5]
    end

    subgraph "Group A (2 consumers)"
        A1["listener-a1"]
        A2["listener-a2"]
    end

    subgraph "Group B (1 consumer)"
        B1["listener-b1"]
    end

    P0 & P1 & P2 --> A1
    P3 & P4 & P5 --> A2

    P0 & P1 & P2 & P3 & P4 & P5 --> B1

    style A1 fill:#4CAF50,color:#fff
    style A2 fill:#2196F3,color:#fff
    style B1 fill:#FF9800,color:#fff
```

**Group A**: Two consumers share 6 partitions (3 each). Each message processed once.
**Group B**: One consumer gets all 6 partitions. Receives ALL messages independently of Group A.

---

## 7. Error Handling

See `ErrorHandlingConfig.java` for the full implementation.

```mermaid
flowchart TD
    A[Record received] --> B[Process record]
    B --> C{Exception thrown?}
    C -->|No| D[Commit offset]
    C -->|Yes| E{Retryable exception?}
    E -->|No| F[Send to DLT immediately]
    E -->|Yes| G{Retry attempts < max?}
    G -->|Yes| H["Wait (backoff interval)"]
    H --> B
    G -->|No| F
    F --> I["Record in DLT with headers:<br/>exception class, message, stack trace,<br/>original topic/partition/offset"]
    I --> D
```

### Non-Retryable Exceptions

These are sent directly to the DLT without retry:
- `JsonProcessingException` (bad data format)
- `SerializationException` (deserialization failure)

---

## 8. Retry Configuration

The module uses `DefaultErrorHandler` with `FixedBackOff`:

```
Attempt 1: Process record           -> fails
  Wait 1 second
Attempt 2: Retry                    -> fails
  Wait 1 second
Attempt 3: Retry                    -> fails
  Wait 1 second
Attempt 4: Retry                    -> fails
  -> Exhausted: Send to DLT
```

For exponential backoff (production recommendation):
```java
ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
backOff.setMaxElapsedTime(60000L);  // Give up after 60 seconds
// Retries at: 1s, 2s, 4s, 8s, 16s, 32s -> DLT
```

---

## 9. Dead Letter Topic (DLT) Setup

```mermaid
graph LR
    subgraph "Normal Flow"
        TOPIC[Source Topic] --> CONSUMER[Consumer]
        CONSUMER --> DB[(Database)]
    end

    subgraph "Error Flow"
        CONSUMER -->|"Exception after retries"| DLT[topic-name.DLT]
        DLT --> MONITOR[Alerting / Monitoring]
        DLT --> REPLAY[Manual Reprocessing]
    end

    style DLT fill:#f44336,color:#fff
```

### DLT Record Headers

When a record is sent to the DLT, these headers are added:

| Header | Content |
|--------|---------|
| `kafka_dlt-exception-fqcn` | Fully qualified exception class name |
| `kafka_dlt-exception-message` | Exception message |
| `kafka_dlt-exception-stacktrace` | Full stack trace |
| `kafka_dlt-original-topic` | Original topic name |
| `kafka_dlt-original-partition` | Original partition number |
| `kafka_dlt-original-offset` | Original offset |
| `kafka_dlt-original-timestamp` | Original record timestamp |

---

## 10. Concurrency Configuration

```mermaid
graph TB
    subgraph "ConcurrentMessageListenerContainer (concurrency=3)"
        subgraph "Thread 1"
            C1["KafkaConsumer 1<br/>Partitions: [0, 1]"]
        end
        subgraph "Thread 2"
            C2["KafkaConsumer 2<br/>Partitions: [2, 3]"]
        end
        subgraph "Thread 3"
            C3["KafkaConsumer 3<br/>Partitions: [4, 5]"]
        end
    end

    C1 --> P01[P0] & P02[P1]
    C2 --> P03[P2] & P04[P3]
    C3 --> P05[P4] & P06[P5]
```

**Rules**:
- `concurrency` should not exceed the number of partitions (excess threads are idle)
- Each thread runs its own `KafkaConsumer` instance
- All consumers in the same factory share the same `group.id`
- Kafka handles partition assignment among the concurrent consumers

**Set concurrency per factory**:
```java
factory.setConcurrency(3);
```

**Override per listener**:
```java
@KafkaListener(topics = "topic", concurrency = "1")
```

---

## 11. Pause/Resume Consumers

Spring Kafka allows pausing and resuming listener containers at runtime via `KafkaListenerEndpointRegistry`.

```mermaid
sequenceDiagram
    participant Client
    participant Controller
    participant Registry as KafkaListenerEndpointRegistry
    participant Container as MessageListenerContainer

    Client->>Controller: POST /listeners/listener-a1/pause
    Controller->>Registry: getListenerContainer("listener-a1")
    Registry->>Container: pause()
    Note over Container: Stops calling poll()<br/>Heartbeats continue<br/>No rebalance triggered
    Container->>Controller: paused
    Controller->>Client: {"status": "paused"}

    Client->>Controller: POST /listeners/listener-a1/resume
    Controller->>Registry: getListenerContainer("listener-a1")
    Registry->>Container: resume()
    Note over Container: Resumes poll() loop
    Container->>Controller: resumed
    Controller->>Client: {"status": "resumed"}
```

**Important**: Pausing stops message processing but keeps the consumer in the group (heartbeats continue). No rebalance is triggered. This is useful for temporary maintenance or backpressure management.

---

## 12. Running the Module

### Prerequisites

1. Start Kafka (from the project root):
   ```bash
   docker-compose up -d
   ```

2. Run the application:
   ```bash
   mvn spring-boot:run -pl module-03-consumers
   ```

### Test Endpoints

```bash
# Send to basic consumer
curl -X POST "http://localhost:8083/api/consumers/basic/send?message=Hello"

# Send batch of 100 messages
curl -X POST "http://localhost:8083/api/consumers/batch/send?count=100"

# Send to manual-ack consumer
curl -X POST "http://localhost:8083/api/consumers/manual/send?message=ProcessMe"

# Send error-triggering message (observe retry + DLT)
curl -X POST "http://localhost:8083/api/consumers/error/send"

# Send to group-demo (observe Group A vs Group B)
curl -X POST "http://localhost:8083/api/consumers/group-demo/send?count=20"

# List all listener containers
curl http://localhost:8083/api/consumers/listeners

# Pause a listener
curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/pause

# Resume a listener
curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/resume
```

### What to Observe

1. **BasicConsumer**: Simple message logging with acknowledgment
2. **BatchConsumer**: Check log for "Received batch of N records"
3. **ManualOffsetConsumer**: Send "ERROR" message to see nack + retry
4. **ConsumerGroupDemo**: Compare logs for Group-A (split) vs Group-B (all messages)
5. **Error Handling**: Send error message, watch retry attempts, then DLT forwarding
6. **Pause/Resume**: Pause listener-a1, send messages, see only listener-a2 receives in Group A
