# Module 01 - Implementation Guide

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Kafka Setup with Docker](#kafka-setup-with-docker)
3. [Spring Boot Project Setup](#spring-boot-project-setup)
4. [Application Configuration](#application-configuration)
5. [First Producer](#first-producer)
6. [First Consumer](#first-consumer)
7. [REST Controller for Testing](#rest-controller-for-testing)
8. [Running & Verifying](#running--verifying)
9. [Kafka CLI Commands Cheat Sheet](#kafka-cli-commands-cheat-sheet)

---

## Prerequisites

Before starting, make sure you have:

| Tool | Version | Verify Command |
|---|---|---|
| **Java JDK** | 17 or higher | `java --version` |
| **Maven** | 3.8+ | `mvn --version` |
| **Docker** | 20+ | `docker --version` |
| **Docker Compose** | v2+ | `docker compose version` |
| **IDE** | IntelliJ IDEA (recommended) or VS Code | -- |

---

## Kafka Setup with Docker

Our project uses a single-broker Kafka setup in **KRaft mode** (no ZooKeeper needed). The configuration is in the root `docker-compose.yml`.

### Step 1: Start Kafka

From the project root directory:

```bash
# Start Kafka broker and Kafka UI
docker compose up -d

# Verify containers are running
docker compose ps

# You should see:
#   kafka      running   0.0.0.0:9092->9092/tcp
#   kafka-ui   running   0.0.0.0:8080->8080/tcp
```

### Step 2: Verify Kafka is Ready

```bash
# Check Kafka logs (wait until you see "Kafka Server started")
docker logs kafka --tail 20

# Open Kafka UI in your browser
# http://localhost:8080
```

### Step 3: Understanding the Docker Setup

```mermaid
graph LR
    subgraph Docker
        K[Kafka Broker<br/>Port 9092<br/>KRaft Mode] --- KUI[Kafka UI<br/>Port 8080]
    end

    App[Spring Boot App<br/>localhost] -- "localhost:9092" --> K
    Browser[Browser] -- "localhost:8080" --> KUI
```

Key environment variables in our `docker-compose.yml`:

| Variable | Value | Purpose |
|---|---|---|
| `KAFKA_NODE_ID` | 1 | Unique ID for this broker |
| `KAFKA_PROCESS_ROLES` | broker,controller | This node acts as both broker AND controller (KRaft) |
| `KAFKA_LISTENERS` | PLAINTEXT://0.0.0.0:9092 | Listen for client connections on port 9092 |
| `KAFKA_ADVERTISED_LISTENERS` | PLAINTEXT://localhost:9092 | Address clients use to connect |
| `KAFKA_NUM_PARTITIONS` | 3 | Default partitions for auto-created topics |
| `CLUSTER_ID` | MkU3OEVBNTcwNTJENDM2Qk | Pre-generated cluster ID (required for KRaft) |

---

## Spring Boot Project Setup

### Project Structure

```
module-01-fundamentals/
├── pom.xml                          # Maven config with spring-kafka dependency
├── EXPLANATION.md                   # Theory & concepts
├── IMPLEMENTATION.md                # This file
├── QUESTIONS.md                     # Assignments & homework
└── src/
    └── main/
        ├── java/com/kafka/fundamentals/
        │   ├── FundamentalsApplication.java     # Main Spring Boot class
        │   ├── config/
        │   │   └── KafkaConfig.java             # Kafka bean configuration
        │   ├── producer/
        │   │   └── SimpleProducer.java          # Producer service
        │   ├── consumer/
        │   │   └── SimpleConsumer.java          # Consumer with @KafkaListener
        │   └── controller/
        │       └── KafkaController.java         # REST endpoints for testing
        └── resources/
            └── application.yml                  # Spring Boot + Kafka config
```

### Dependencies (pom.xml)

The `pom.xml` includes three key dependencies:

```xml
<!-- Core Spring Boot starter -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter</artifactId>
</dependency>

<!-- Spring Kafka integration -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>

<!-- Spring Web for REST endpoints -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
```

### Build the Project

```bash
# From the project root
mvn clean compile -pl module-01-fundamentals
```

---

## Application Configuration

### application.yml Explained

```yaml
# ============================================================
# Spring Boot + Kafka Configuration
# ============================================================
spring:
  application:
    name: kafka-fundamentals    # Application name (used in logging)

  kafka:
    # ----------------------------------------------------------
    # Bootstrap Servers
    # ----------------------------------------------------------
    # The address of the Kafka broker(s) to connect to.
    # This is the FIRST connection point -- Kafka will then
    # provide metadata about all other brokers in the cluster.
    # For multiple brokers: "localhost:9092,localhost:9093"
    bootstrap-servers: localhost:9092

    # ----------------------------------------------------------
    # Producer Configuration
    # ----------------------------------------------------------
    producer:
      # Serializer for the message KEY (converts key to bytes)
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      # Serializer for the message VALUE (converts value to bytes)
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

    # ----------------------------------------------------------
    # Consumer Configuration
    # ----------------------------------------------------------
    consumer:
      # Consumer Group ID -- consumers with the same group ID
      # cooperate to consume from the topic (load balancing)
      group-id: fundamentals-group
      # Deserializer for the message KEY (converts bytes back)
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      # Deserializer for the message VALUE (converts bytes back)
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      # Where to start reading if no committed offset exists:
      #   "earliest" = from the beginning of the topic
      #   "latest"   = only new messages (default)
      auto-offset-reset: earliest
```

---

## First Producer

### How it Works

```mermaid
sequenceDiagram
    participant Controller as REST Controller
    participant Producer as SimpleProducer
    participant KT as KafkaTemplate
    participant Kafka as Kafka Broker

    Controller->>Producer: sendMessage("Hello Kafka!")
    Producer->>KT: send(topic, message)
    KT->>Kafka: ProducerRecord (serialized)
    Kafka-->>KT: RecordMetadata (topic, partition, offset)
    KT-->>Producer: CompletableFuture<SendResult>
    Producer-->>Controller: Success response
```

### SimpleProducer.java -- Key Points

The `SimpleProducer` class demonstrates two patterns:

1. **Asynchronous send (fire-and-forget with callback)**: The default. `KafkaTemplate.send()` returns a `CompletableFuture`. You attach callbacks for success/failure, but the calling thread is not blocked.

2. **Synchronous send (blocking)**: Call `.get()` on the future to block until the broker acknowledges. Useful when you need to guarantee the message was written before proceeding.

```java
// Async (non-blocking) -- preferred for high throughput
kafkaTemplate.send(topic, message)
    .whenComplete((result, ex) -> {
        if (ex == null) {
            // success -- log partition and offset
        } else {
            // failure -- handle error
        }
    });

// Sync (blocking) -- use when you need confirmation
SendResult<String, String> result = kafkaTemplate.send(topic, message).get();
// This line only executes AFTER Kafka acknowledges the write
```

---

## First Consumer

### How it Works

```mermaid
sequenceDiagram
    participant Kafka as Kafka Broker
    participant Listener as @KafkaListener
    participant Consumer as SimpleConsumer

    loop Continuous Polling
        Listener->>Kafka: poll() for new messages
        Kafka-->>Listener: ConsumerRecords batch
        Listener->>Consumer: consume(message) for each record
        Consumer->>Consumer: Process message (log it)
        Listener->>Kafka: Commit offset
    end
```

### SimpleConsumer.java -- Key Points

The `@KafkaListener` annotation does the heavy lifting:

```java
@KafkaListener(topics = "fundamentals-topic", groupId = "fundamentals-group")
public void consume(ConsumerRecord<String, String> record) {
    // record.topic()     --> which topic
    // record.partition()  --> which partition
    // record.offset()     --> position in the partition
    // record.key()        --> message key (can be null)
    // record.value()      --> the actual message content
    // record.timestamp()  --> when it was produced
}
```

Spring Kafka manages the consumer lifecycle:
- Creates a consumer thread that continuously polls Kafka
- Deserializes messages using the configured deserializers
- Calls your listener method for each message
- Commits offsets automatically (by default)

---

## REST Controller for Testing

The `KafkaController` provides HTTP endpoints to trigger message production:

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/kafka/send?message=Hello` | Send a message (async) |
| POST | `/api/kafka/send-with-key?key=user1&message=Hello` | Send with a key |
| POST | `/api/kafka/send-sync?message=Hello` | Send synchronously |

---

## Running & Verifying

### Step 1: Start Kafka

```bash
docker compose up -d
```

### Step 2: Run the Spring Boot Application

```bash
# From project root
mvn spring-boot:run -pl module-01-fundamentals
```

Or run `FundamentalsApplication.java` directly from your IDE.

### Step 3: Send a Message

```bash
# Send a simple message
curl -X POST "http://localhost:8081/api/kafka/send?message=Hello%20Kafka"

# Send with a key
curl -X POST "http://localhost:8081/api/kafka/send-with-key?key=user-1&message=User%20logged%20in"

# Send synchronously
curl -X POST "http://localhost:8081/api/kafka/send-sync?message=Important%20message"
```

### Step 4: Check the Logs

In the application console, you should see output like:

```
[Producer] Sent message: "Hello Kafka" | Topic: fundamentals-topic | Partition: 1 | Offset: 0
[Consumer] Received: "Hello Kafka" | Topic: fundamentals-topic | Partition: 1 | Offset: 0 | Key: null
```

### Step 5: Verify in Kafka UI

Open [http://localhost:8080](http://localhost:8080) and:
1. Click on **Topics** in the sidebar
2. Find `fundamentals-topic`
3. Click on **Messages** to see the messages you sent
4. Explore **Partitions** to see the distribution

---

## Kafka CLI Commands Cheat Sheet

All Kafka CLI tools are inside the Kafka Docker container. Use `docker exec` to run them.

### Topic Management

```bash
# List all topics
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Create a topic with 3 partitions and replication factor 1
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic my-first-topic \
  --partitions 3 --replication-factor 1

# Describe a topic (shows partitions, replicas, leader)
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic my-first-topic

# Delete a topic
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic my-first-topic
```

### Console Producer

```bash
# Produce messages interactively (type messages, press Enter to send)
docker exec -it kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic

# Produce with keys (key.separator is the delimiter between key and value)
docker exec -it kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic \
  --property key.separator=: \
  --property parse.key=true
# Then type: myKey:myValue
```

### Console Consumer

```bash
# Consume new messages (from now onwards)
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic

# Consume from the beginning of the topic
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic \
  --from-beginning

# Consume and show key, value, timestamp, and partition
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic \
  --from-beginning \
  --property print.key=true \
  --property print.timestamp=true \
  --property print.partition=true

# Consume with a specific consumer group
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic my-first-topic \
  --group my-test-group \
  --from-beginning
```

### Consumer Group Management

```bash
# List all consumer groups
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --list

# Describe a consumer group (shows lag, offsets, partition assignment)
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group fundamentals-group

# Reset offsets to the beginning (consumer group must be INACTIVE)
docker exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group fundamentals-group \
  --topic my-first-topic \
  --reset-offsets --to-earliest --execute
```

### Useful Inspection Commands

```bash
# Check broker configuration
docker exec kafka kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --entity-type brokers --entity-name 1 --describe

# Check topic configuration
docker exec kafka kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name my-first-topic --describe

# View Kafka log directory sizes
docker exec kafka kafka-log-dirs.sh \
  --bootstrap-server localhost:9092 --describe
```

---

## Architecture Diagram -- What We Built

```mermaid
graph TB
    subgraph "Your Machine"
        subgraph "Spring Boot App (port 8081)"
            Controller["REST Controller<br/>/api/kafka/*"]
            Producer[SimpleProducer<br/>KafkaTemplate]
            Consumer["SimpleConsumer<br/>@KafkaListener"]
        end

        subgraph "Docker"
            Kafka["Kafka Broker<br/>localhost:9092<br/>KRaft Mode"]
            KafkaUI["Kafka UI<br/>localhost:8080"]
        end
    end

    You[You / curl / Postman] -->|"HTTP POST"| Controller
    Controller --> Producer
    Producer -->|"send()"| Kafka
    Kafka -->|"poll()"| Consumer
    Kafka --- KafkaUI
    You -->|"Browse"| KafkaUI
```

---

## Troubleshooting

| Issue | Solution |
|---|---|
| `Connection refused localhost:9092` | Make sure Kafka container is running: `docker compose ps` |
| Topic auto-creation not working | Check `KAFKA_AUTO_CREATE_TOPICS_ENABLE` is not set to false |
| Consumer not receiving messages | Check consumer group ID matches, check `auto-offset-reset` is `earliest` |
| Port 8080 already in use | Change Kafka UI port in `docker-compose.yml` or stop the conflicting service |
| Port 8081 already in use | Change `server.port` in `application.yml` |

---

**Next**: Try the exercises in [QUESTIONS.md](./QUESTIONS.md) to solidify your understanding.
