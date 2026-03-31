# Module 12 - Share Consumers: Implementation Guide

> This guide walks you through implementing share consumers step by step.
> Since Spring Kafka does not yet have native share consumer support (no `@ShareKafkaListener`),
> we use the raw `KafkaShareConsumer` API and integrate it with Spring Boot manually.

---

## Table of Contents

1. [Environment Setup](#1-environment-setup)
2. [Docker Setup for Kafka 4.0+](#2-docker-setup-for-kafka-40)
3. [Project Configuration](#3-project-configuration)
4. [KafkaShareConsumer API Deep Dive](#4-kafkashareconsumer-api-deep-dive)
5. [Implementing a Basic Share Consumer](#5-implementing-a-basic-share-consumer)
6. [Implementing a Task Distribution System](#6-implementing-a-task-distribution-system)
7. [Handling Failures and Redelivery](#7-handling-failures-and-redelivery)
8. [Monitoring Share Groups](#8-monitoring-share-groups)
9. [CLI Commands for Share Groups](#9-cli-commands-for-share-groups)
10. [Comparison: Consumer Group vs Share Group](#10-comparison-consumer-group-vs-share-group)

---

## 1. Environment Setup

### Prerequisites

- **Java 17+** (required for Kafka 4.0 client libraries)
- **Apache Kafka 4.0+** (first release with share group support)
- **Maven 3.8+**
- **Docker** and **Docker Compose** (for local Kafka setup)

### Kafka Client Dependency

Share groups require the Kafka 4.0+ client library. Our `pom.xml` uses the kafka-clients dependency managed by the parent project:

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <!-- Version managed by Spring Boot parent; ensure it is 4.0+ -->
</dependency>
```

> **Important:** If your Spring Boot version ships with a Kafka client older than 4.0,
> you must override the version in your `pom.xml`:
> ```xml
> <properties>
>     <kafka.version>4.0.0</kafka.version>
> </properties>
> ```

---

## 2. Docker Setup for Kafka 4.0+

Kafka 4.0 runs in **KRaft mode** by default (no ZooKeeper). Here is a Docker Compose setup:

```yaml
# docker-compose-share-groups.yml
version: '3.8'

services:
  kafka:
    image: apache/kafka:4.0.0
    hostname: kafka
    container_name: kafka-share-groups
    ports:
      - "9092:9092"
    environment:
      # KRaft mode configuration
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT

      # ===================================================
      # Share Group Configuration (CRITICAL!)
      # ===================================================
      # Enable share groups on the broker
      KAFKA_GROUP_SHARE_ENABLE: "true"

      # How long a record is locked to a consumer before timeout
      KAFKA_SHARE_RECORD_LOCK_DURATION_MS: "30000"

      # Max times a record is delivered before being archived
      KAFKA_SHARE_GROUP_MAX_DELIVERY_COUNT: "5"

      # Max number of share groups
      KAFKA_SHARE_GROUP_MAX_GROUPS: "10"

      # Max consumers per share group
      KAFKA_SHARE_GROUP_MAX_SIZE: "200"

      # General broker settings
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_LOG_DIRS: /tmp/kraft-combined-logs
      CLUSTER_ID: "share-groups-demo-cluster-001"
```

### Starting the Environment

```bash
# Start Kafka with share group support
docker compose -f docker-compose-share-groups.yml up -d

# Verify Kafka is running
docker exec kafka-share-groups kafka-broker-api-versions.sh \
    --bootstrap-server localhost:9092 | head -5

# Create a topic for share group testing
docker exec kafka-share-groups kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create \
    --topic task-queue \
    --partitions 3 \
    --replication-factor 1
```

```mermaid
graph TB
    subgraph "Docker Environment"
        K["Kafka 4.0 (KRaft)<br/>Port 9092<br/>share groups enabled"]
    end

    subgraph "Your Application (Spring Boot)"
        P["TaskProducer"]
        SC1["ShareConsumer 1"]
        SC2["ShareConsumer 2"]
        SC3["ShareConsumer 3"]
    end

    P -->|"Produce tasks"| K
    K -->|"Distribute tasks"| SC1
    K -->|"Distribute tasks"| SC2
    K -->|"Distribute tasks"| SC3
```

---

## 3. Project Configuration

### 3.1 application.yml

The application configuration lives in `src/main/resources/application.yml`:

```yaml
server:
  port: 8092

spring:
  application:
    name: module-12-share-consumers
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer

app:
  kafka:
    topics:
      tasks: module12-task-queue
    share-group:
      group-id: module12-task-workers
      record-lock-duration-ms: 30000
      max-delivery-count: 5
      consumer-count: 3
```

### 3.2 ShareConsumerConfig.java

Since Spring Kafka does not have native share consumer support, we build the configuration manually:

```mermaid
graph TD
    subgraph "Configuration Flow"
        YML["application.yml"] -->|"@Value injection"| Config["ShareConsumerConfig"]
        Config -->|"Creates Properties"| Props["Share Consumer Properties<br/>group.id, group.type=share, etc."]
        Props -->|"Passed to"| KSC["KafkaShareConsumer<br/>(raw Kafka client)"]
    end
```

The config class provides a `Properties` object that the `KafkaShareConsumer` constructor requires. Key points:
- `group.type` is set to `share` (this is what makes it a share consumer)
- No `enable.auto.commit` (share consumers don't commit offsets)
- No `partition.assignment.strategy` (share consumers don't do partition assignment)

---

## 4. KafkaShareConsumer API Deep Dive

### 4.1 Lifecycle

```mermaid
sequenceDiagram
    participant App as Application
    participant SC as KafkaShareConsumer
    participant Broker as Kafka Broker

    App->>SC: new KafkaShareConsumer(props)
    App->>SC: subscribe(["task-queue"])
    SC->>Broker: JoinGroup (share)

    loop Processing Loop
        App->>SC: poll(Duration.ofMillis(1000))
        SC->>Broker: ShareFetch request
        Broker->>SC: Records (state: Acquired)

        Note over App: Process each record

        App->>SC: acknowledge(record, ACCEPT)
        Note over SC: Batches acks internally

        Note over SC: Acks sent on next poll() or commitSync()
    end

    App->>SC: close()
    SC->>Broker: LeaveGroup
```

### 4.2 Core Methods

#### `subscribe(Collection<String> topics)`
Subscribes the share consumer to one or more topics. All consumers in the share group receive records from all subscribed topics and all partitions.

```java
shareConsumer.subscribe(List.of("task-queue"));
// Can subscribe to multiple topics:
shareConsumer.subscribe(List.of("task-queue", "priority-tasks"));
```

#### `poll(Duration timeout)`
Fetches records from the broker. Returns `ConsumerRecords<K, V>` just like the traditional consumer. Records returned are in the **Acquired** state with a lock held by this consumer.

```java
ConsumerRecords<String, String> records = shareConsumer.poll(Duration.ofMillis(1000));
for (ConsumerRecord<String, String> record : records) {
    // Each record is locked to this consumer
    // Process it and then acknowledge
}
```

#### `acknowledge(ConsumerRecord<K, V> record)`
Acknowledges a record with ACCEPT (default). Moves the record to Acknowledged state.

```java
shareConsumer.acknowledge(record); // Same as acknowledge(record, AcknowledgeType.ACCEPT)
```

#### `acknowledge(ConsumerRecord<K, V> record, AcknowledgeType type)`
Acknowledges a record with a specific type:

```java
// Successfully processed
shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);

// Permanently unprocessable (poison pill) - archive it
shareConsumer.acknowledge(record, AcknowledgeType.REJECT);

// Temporary failure - release for another consumer to try
shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);
```

#### `close()` / `close(Duration timeout)`
Closes the consumer, releasing all acquired records.

```java
shareConsumer.close(); // Blocks until all pending acks are sent
shareConsumer.close(Duration.ofSeconds(10)); // With timeout
```

### 4.3 Implicit Acknowledgment

If you call `poll()` again without explicitly acknowledging records from the previous poll, the records are **implicitly acknowledged with ACCEPT**. This provides a simple "happy path" where you just process and poll again:

```java
while (running) {
    ConsumerRecords<String, String> records = shareConsumer.poll(Duration.ofMillis(1000));
    for (ConsumerRecord<String, String> record : records) {
        process(record);
        // No explicit ack needed -- next poll() will implicitly ACCEPT
    }
    // Next poll() sends implicit ACCEPTs for all records from previous poll
}
```

However, if you want to RELEASE or REJECT specific records, you must explicitly acknowledge them before the next `poll()`.

```mermaid
graph TD
    POLL1["poll() → Records A, B, C"] --> PROC["Process records"]
    PROC --> Q{"Any failures?"}
    Q -->|"No"| POLL2["poll() again<br/>Implicit ACCEPT for A, B, C"]
    Q -->|"Yes, C failed"| ACK["acknowledge(A, ACCEPT)<br/>acknowledge(B, ACCEPT)<br/>acknowledge(C, RELEASE)"]
    ACK --> POLL3["poll() again<br/>Picks up new records + possibly C again"]
```

---

## 5. Implementing a Basic Share Consumer

### 5.1 Architecture

```mermaid
graph TB
    subgraph "Spring Boot Application"
        Main["ShareConsumersApplication<br/>@SpringBootApplication"]
        Config["ShareConsumerConfig<br/>@Configuration"]
        BSC["BasicShareConsumer<br/>@Component"]
        Controller["ShareConsumerController<br/>@RestController"]
        Producer["TaskProducer<br/>@Component"]

        Main --> Config
        Main --> BSC
        Main --> Controller
        Main --> Producer

        Config -->|"Provides Properties"| BSC
        Controller -->|"Triggers"| Producer
    end

    subgraph "Kafka Cluster"
        Topic["task-queue topic<br/>(3 partitions)"]
    end

    Producer -->|"Send tasks"| Topic
    Topic -->|"Share group: task-workers"| BSC
```

### 5.2 The Basic Share Consumer Pattern

The BasicShareConsumer uses a background thread to continuously poll Kafka. Spring manages its lifecycle (start on application startup, stop on shutdown).

```java
// Simplified flow:
@PostConstruct
public void start() {
    // 1. Create KafkaShareConsumer with share group properties
    // 2. Subscribe to topic
    // 3. Start background thread with poll loop
}

// Background thread:
while (running) {
    ConsumerRecords<K, V> records = shareConsumer.poll(Duration.ofMillis(1000));
    for (ConsumerRecord<K, V> record : records) {
        try {
            processRecord(record);
            shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);
        } catch (TemporaryException e) {
            shareConsumer.acknowledge(record, AcknowledgeType.RELEASE); // retry
        } catch (PermanentException e) {
            shareConsumer.acknowledge(record, AcknowledgeType.REJECT); // give up
        }
    }
}

@PreDestroy
public void stop() {
    running = false;
    shareConsumer.close();
}
```

### 5.3 Multiple Consumer Instances

To demonstrate the share group behavior, our application starts multiple share consumer instances in the same share group:

```mermaid
graph LR
    subgraph "Single JVM (Spring Boot App)"
        T1["Consumer Thread 1<br/>KafkaShareConsumer"]
        T2["Consumer Thread 2<br/>KafkaShareConsumer"]
        T3["Consumer Thread 3<br/>KafkaShareConsumer"]
    end

    subgraph "Kafka"
        P0["Partition 0"]
        P1["Partition 1"]
        P2["Partition 2"]
    end

    T1 <-->|"Share Group"| P0
    T1 <-->|"Share Group"| P1
    T1 <-->|"Share Group"| P2
    T2 <-->|"Share Group"| P0
    T2 <-->|"Share Group"| P1
    T2 <-->|"Share Group"| P2
    T3 <-->|"Share Group"| P0
    T3 <-->|"Share Group"| P1
    T3 <-->|"Share Group"| P2

    Note["All 3 consumers read from ALL partitions.<br/>Records are distributed, not duplicated."]
```

---

## 6. Implementing a Task Distribution System

### 6.1 Architecture Overview

```mermaid
graph TB
    subgraph "REST API"
        EP1["/api/share/tasks/submit<br/>POST - Submit single task"]
        EP2["/api/share/tasks/batch<br/>POST - Submit batch of tasks"]
        EP3["/api/share/status<br/>GET - View consumer status"]
    end

    subgraph "Producer"
        TP["TaskProducer<br/>Serializes Task to JSON<br/>Sends to Kafka"]
    end

    subgraph "Kafka"
        TQ["module12-task-queue<br/>(3 partitions)"]
    end

    subgraph "Share Group: task-workers"
        TDC1["TaskDistributionConsumer 1<br/>Processes tasks"]
        TDC2["TaskDistributionConsumer 2<br/>Processes tasks"]
        TDC3["TaskDistributionConsumer 3<br/>Processes tasks"]
    end

    EP1 --> TP
    EP2 --> TP
    TP --> TQ
    TQ --> TDC1
    TQ --> TDC2
    TQ --> TDC3
```

### 6.2 Task Model

The `Task` POJO represents a unit of work:

```java
public class Task {
    private String taskId;          // Unique identifier
    private String taskType;        // e.g., "IMAGE_RESIZE", "EMAIL_SEND"
    private String payload;         // Task-specific data (JSON)
    private int priority;           // 1 (low) to 5 (high)
    private long createdAt;         // Epoch millis
}
```

### 6.3 Processing Flow

```mermaid
sequenceDiagram
    participant Client as REST Client
    participant Controller as ShareConsumerController
    participant Producer as TaskProducer
    participant Kafka as Kafka Broker
    participant Worker as TaskDistributionConsumer

    Client->>Controller: POST /api/share/tasks/submit
    Controller->>Producer: submitTask(task)
    Producer->>Kafka: send("task-queue", task)
    Kafka-->>Producer: RecordMetadata

    Note over Kafka: Record is Available

    Worker->>Kafka: poll()
    Kafka->>Worker: Task record (Acquired)

    alt Task succeeds
        Worker->>Worker: Process task (simulate work)
        Worker->>Kafka: acknowledge(record, ACCEPT)
        Note over Kafka: Record Acknowledged ✓
    else Temporary failure
        Worker->>Kafka: acknowledge(record, RELEASE)
        Note over Kafka: Record Available again
        Note over Kafka: Another worker picks it up
    else Permanent failure (poison pill)
        Worker->>Kafka: acknowledge(record, REJECT)
        Note over Kafka: Record Archived ✗
    end
```

---

## 7. Handling Failures and Redelivery

### 7.1 Failure Classification

A critical design decision is classifying failures into **temporary** (retriable) and **permanent** (non-retriable):

```mermaid
graph TD
    E["Exception during processing"] --> Q{"Exception type?"}

    Q -->|"IOException<br/>TimeoutException<br/>ServiceUnavailableException<br/>ConnectionException"| TEMP["Temporary Failure"]
    Q -->|"JsonParseException<br/>ValidationException<br/>IllegalArgumentException<br/>NullPointerException"| PERM["Permanent Failure"]
    Q -->|"Unknown"| TEMP2["Treat as Temporary<br/>(safe default)"]

    TEMP --> RELEASE["acknowledge(RELEASE)<br/>Record returns to Available<br/>Will be retried by another consumer"]
    PERM --> REJECT["acknowledge(REJECT)<br/>Record archived permanently<br/>Log for investigation"]
    TEMP2 --> RELEASE
```

### 7.2 Redelivery Flow

```mermaid
sequenceDiagram
    participant B as Broker
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant W3 as Worker 3

    Note over B: Task T1 Available (delivery_count=0)

    W1->>B: poll()
    B->>W1: Task T1 (delivery_count=1)
    Note over W1: Processing fails!
    W1->>B: acknowledge(T1, RELEASE)
    Note over B: T1 → Available (delivery_count=1)

    W2->>B: poll()
    B->>W2: Task T1 (delivery_count=2)
    Note over W2: Processing fails again!
    W2->>B: acknowledge(T1, RELEASE)
    Note over B: T1 → Available (delivery_count=2)

    W3->>B: poll()
    B->>W3: Task T1 (delivery_count=3)
    Note over W3: Processing SUCCEEDS! ✓
    W3->>B: acknowledge(T1, ACCEPT)
    Note over B: T1 → Acknowledged ✓
```

### 7.3 Handling Poison Pills

A "poison pill" is a record that always fails processing, no matter which consumer tries:

```mermaid
graph TD
    PP["Poison Pill Record"] -->|"Attempt 1"| W1["Worker 1: RELEASE"]
    W1 -->|"Attempt 2"| W2["Worker 2: RELEASE"]
    W2 -->|"Attempt 3"| W3["Worker 3: RELEASE"]
    W3 -->|"Attempt 4"| W4["Worker 1: RELEASE"]
    W4 -->|"Attempt 5"| W5["Worker 2: delivery_count=5"]
    W5 -->|"Max delivery exceeded"| ARCH["ARCHIVED by broker<br/>Record will not be retried"]

    ARCH --> LOG["Application should log<br/>the archived record for<br/>investigation"]

    style ARCH fill:#ff6666,color:#fff
```

**Best practices for poison pills:**
1. **Detect early**: If the record fails parsing or validation, REJECT immediately (don't waste delivery attempts)
2. **Log details**: When releasing, log the failure reason, record offset, and delivery count
3. **Monitor delivery count**: Alert when records are approaching max delivery count
4. **Dead-letter handling**: Consider producing failed tasks to a separate DLT topic before they are archived

### 7.4 Lock Timeout Handling

If your processing takes longer than the lock duration, the broker will return the record to Available state, causing duplicate processing:

```mermaid
sequenceDiagram
    participant B as Broker
    participant W1 as Worker 1
    participant W2 as Worker 2

    W1->>B: poll()
    B->>W1: Task T1 (lock=30s)

    Note over W1: Processing takes 45s...<br/>(longer than lock timeout!)

    Note over B: 30s passed, lock expired!<br/>T1 → Available

    W2->>B: poll()
    B->>W2: Task T1 (redelivered!)

    Note over W2: Processes T1 in 10s
    W2->>B: acknowledge(T1, ACCEPT)
    Note over B: T1 → Acknowledged ✓

    Note over W1: Finally done after 45s
    W1->>B: acknowledge(T1, ACCEPT)
    Note over B: T1 already Acknowledged<br/>Ack ignored (but no error)

    Note over W1,W2: T1 was processed TWICE!<br/>Processing must be IDEMPOTENT!
```

**Mitigation strategies:**
1. Set `share.record.lock.duration.ms` longer than your worst-case processing time
2. Make processing idempotent (use task IDs for deduplication)
3. Break large tasks into smaller subtasks
4. Use a distributed lock (Redis, database) for critical sections

---

## 8. Monitoring Share Groups

### 8.1 Key Metrics to Monitor

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| Records acquired | Records currently locked by consumers | High = consumers are slow |
| Records acknowledged | Records successfully processed (throughput) | Low = throughput drop |
| Records released | Records sent back for retry | High = failures increasing |
| Records archived | Records that exceeded max delivery count | Any = investigate |
| Delivery count distribution | How many retries records need | Many retries = unstable processing |
| Lock timeout rate | How often locks expire | High = lock duration too short or consumers too slow |
| Consumer count | Number of active consumers in share group | Zero = all consumers down |

### 8.2 JMX Metrics

Kafka exposes share group metrics via JMX:

```
# Consumer metrics
kafka.consumer:type=share-consumer-metrics,client-id=*
  - records-consumed-rate
  - records-consumed-total
  - acknowledge-rate
  - acknowledge-total

# Broker metrics
kafka.server:type=share-group-metrics
  - share-group-count
  - share-partition-count
  - records-acquired-rate
  - records-acknowledged-rate
  - records-released-rate
  - records-archived-rate
```

### 8.3 Monitoring Architecture

```mermaid
graph TB
    subgraph "Kafka Cluster"
        B["Broker<br/>JMX Metrics"]
    end

    subgraph "Share Consumers"
        SC["Consumer<br/>JMX Metrics"]
    end

    subgraph "Monitoring Stack"
        JMX["JMX Exporter"]
        Prom["Prometheus"]
        Graf["Grafana Dashboard"]
    end

    B --> JMX
    SC --> JMX
    JMX --> Prom
    Prom --> Graf

    subgraph "Grafana Dashboard"
        G1["Share group consumer count"]
        G2["Records acquired / acknowledged / released / archived"]
        G3["Lock timeout rate"]
        G4["Delivery count distribution"]
    end
```

---

## 9. CLI Commands for Share Groups

Kafka 4.0+ includes CLI tools for managing and inspecting share groups.

### 9.1 Listing Share Groups

```bash
# List all groups (consumer groups + share groups)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# List only share groups (look for group.type=share)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list --type share
```

### 9.2 Describing a Share Group

```bash
# Show share group details: members, subscriptions, state
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group task-workers --type share
```

Expected output:
```
GROUP           TYPE    STATE    MEMBER_COUNT  SUBSCRIPTIONS
task-workers    share   Stable   3             [task-queue]

MEMBER_ID                                    HOST            CLIENT_ID
consumer-1-abc123                            /192.168.1.10   consumer-1
consumer-2-def456                            /192.168.1.11   consumer-2
consumer-3-ghi789                            /192.168.1.12   consumer-3
```

### 9.3 Console Share Consumer

```bash
# Start a console share consumer (for testing)
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic task-queue \
    --group task-workers \
    --group-type share
```

### 9.4 Deleting a Share Group

```bash
# Delete a share group (must have no active members)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --delete --group task-workers --type share
```

### 9.5 Producing Test Messages

```bash
# Produce test tasks
kafka-console-producer.sh --bootstrap-server localhost:9092 \
    --topic task-queue \
    --property "key.separator=:" \
    --property "parse.key=true"

# Then type:
# task-1:{"taskId":"task-1","taskType":"EMAIL","payload":"user@example.com","priority":3}
# task-2:{"taskId":"task-2","taskType":"RESIZE","payload":"image.jpg","priority":5}
```

---

## 10. Comparison: Consumer Group vs Share Group

### 10.1 Same Use Case, Two Approaches

Let's implement the same task distribution system using both approaches:

```mermaid
graph TB
    subgraph "Approach 1: Consumer Group"
        direction TB
        T1["task-queue<br/>(6 partitions)"]
        T1 --> CG1["Consumer 1 → P0, P1"]
        T1 --> CG2["Consumer 2 → P2, P3"]
        T1 --> CG3["Consumer 3 → P4, P5"]
        CG_NOTE["Max 6 consumers.<br/>If Consumer 1 is slow, P0+P1 tasks queue up.<br/>Failure → rebalance (disrupts all consumers).<br/>Need DLT for failed records."]
    end

    subgraph "Approach 2: Share Group"
        direction TB
        T2["task-queue<br/>(3 partitions)"]
        T2 --> SG1["Consumer 1"]
        T2 --> SG2["Consumer 2"]
        T2 --> SG3["Consumer 3"]
        T2 --> SG4["Consumer 4"]
        T2 --> SG5["Consumer 5"]
        T2 --> SG6["Consumer 6+"]
        SG_NOTE["Unlimited consumers.<br/>Slow consumer → others pick up slack.<br/>Failure → lock timeout, no disruption.<br/>Built-in retry via RELEASE."]
    end
```

### 10.2 Code Comparison

#### Consumer Group Approach (Traditional)

```java
// Consumer Group: Must handle partition assignment, offset commits, DLT
@KafkaListener(topics = "task-queue", groupId = "task-workers")
public void processTask(ConsumerRecord<String, String> record,
                        Acknowledgment ack) {
    try {
        Task task = objectMapper.readValue(record.value(), Task.class);
        executeTask(task);
        ack.acknowledge(); // Commit offset
    } catch (Exception e) {
        // No built-in retry! Must implement DLT or retry topic manually
        sendToDeadLetterTopic(record, e);
        ack.acknowledge(); // Must commit to move forward
    }
}
// Limitations:
// - Max consumers = partition count
// - If this consumer is slow, its partitions queue up
// - Rebalance if consumer crashes (disrupts group)
// - Manual DLT implementation for failures
```

#### Share Group Approach

```java
// Share Group: Per-record ack, built-in retry, no partition binding
ConsumerRecords<String, String> records = shareConsumer.poll(Duration.ofMillis(1000));
for (ConsumerRecord<String, String> record : records) {
    try {
        Task task = objectMapper.readValue(record.value(), Task.class);
        executeTask(task);
        shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);
    } catch (TemporaryException e) {
        // Release: another consumer will retry this specific record
        shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);
    } catch (PermanentException e) {
        // Reject: record is archived, won't be retried
        shareConsumer.acknowledge(record, AcknowledgeType.REJECT);
    }
}
// Advantages:
// - Unlimited consumers
// - Built-in per-record retry
// - No rebalancing
// - Fine-grained failure handling
```

### 10.3 Performance Comparison

| Metric | Consumer Group (6 partitions, 6 consumers) | Share Group (3 partitions, 6 consumers) |
|--------|---------------------------------------------|------------------------------------------|
| Max throughput | Limited by slowest consumer's partitions | Evenly distributed across all consumers |
| Scaling | Add partitions + consumers (disruptive) | Just add consumers (seamless) |
| Failure recovery | Rebalance (seconds to minutes) | Lock timeout (configurable, default 30s) |
| Ordering | Yes (per-partition) | No |
| Broker overhead | Low (one offset per partition) | Moderate (per-record state) |
| Client complexity | Moderate (offset management) | Low (just ack per record) |

---

## Implementation File Reference

The Java source files for this module are located at:

```
module-12-share-consumers/
├── pom.xml
├── EXPLANATION.md
├── IMPLEMENTATION.md
├── QUESTIONS.md
└── src/main/
    ├── java/com/kafka/shareconsumers/
    │   ├── ShareConsumersApplication.java       # Main Spring Boot application
    │   ├── config/
    │   │   └── ShareConsumerConfig.java          # Share consumer properties & beans
    │   ├── consumer/
    │   │   ├── BasicShareConsumer.java            # Simple share consumer with poll loop
    │   │   └── TaskDistributionConsumer.java      # Task queue pattern implementation
    │   ├── producer/
    │   │   └── TaskProducer.java                  # Produces tasks to Kafka
    │   ├── model/
    │   │   └── Task.java                          # Task POJO
    │   └── controller/
    │       └── ShareConsumerController.java       # REST endpoints for demo
    └── resources/
        └── application.yml                        # Application configuration
```

Each file is heavily commented to explain every line. Start with `ShareConsumersApplication.java` and follow the imports.
