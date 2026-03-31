# Module 01 - Kafka Fundamentals & Setup

## Table of Contents

1. [What is Apache Kafka?](#what-is-apache-kafka)
2. [History & Origins](#history--origins)
3. [Why Kafka?](#why-kafka)
4. [Kafka vs Traditional Messaging](#kafka-vs-traditional-messaging)
5. [Core Concepts](#core-concepts)
6. [Kafka Ecosystem](#kafka-ecosystem)
7. [Real-World Use Cases](#real-world-use-cases)
8. [Further Reading](#further-reading)

---

## What is Apache Kafka?

Apache Kafka is a **distributed event streaming platform** capable of handling trillions of events per day. At its core, Kafka is a distributed commit log -- it takes messages (events) from producers, stores them durably and in order, and makes them available for consumers to read.

Think of Kafka as a highly scalable, fault-tolerant, publish-subscribe messaging system -- but it goes far beyond traditional messaging. Kafka is designed for:

- **High throughput**: Millions of messages per second
- **Low latency**: Single-digit millisecond delivery
- **Durability**: Messages are persisted to disk and replicated across brokers
- **Scalability**: Horizontally scalable by adding more brokers and partitions
- **Fault tolerance**: Automatic failover with data replication

Unlike traditional message queues where messages are deleted after consumption, Kafka **retains messages for a configurable duration** (or forever), allowing multiple consumers to read the same data independently.

---

## History & Origins

### The LinkedIn Story

Kafka was born at **LinkedIn** around 2010-2011. LinkedIn's engineering team was struggling with a fundamental problem: they had dozens of systems that needed to exchange data (user activity tracking, metrics, log aggregation, etc.), and each pair of systems had its own custom pipeline. The result was a tangled web of point-to-point integrations that was impossible to maintain.

```
Before Kafka at LinkedIn:

System A ----> System D
System A ----> System E
System B ----> System D
System B ----> System F
System C ----> System E
System C ----> System F

(Every system talks to every other system = N x N connections)
```

### Jay Kreps and the Team

**Jay Kreps**, along with **Neha Narkhede** and **Jun Rao**, designed and built Kafka to solve this integration nightmare. Their vision was a single, unified platform that could serve as the central nervous system for all data pipelines.

Jay Kreps later co-founded **Confluent**, the company behind the commercial Kafka ecosystem.

### Why the Name "Kafka"?

Jay Kreps named the project after the author **Franz Kafka**, the Czech novelist known for works like *The Metamorphosis* and *The Trial*. Kreps has said that the name was chosen because:

1. The system was designed for writing (producing messages), and Kafka was a writer
2. He simply liked the name -- it sounded cool for an open-source project

Kafka was **open-sourced in early 2011** and became a top-level **Apache project in 2012**. Today it is one of the most widely adopted distributed systems in the world, used by over 80% of Fortune 100 companies.

---

## Why Kafka?

### Problems Kafka Solves

#### 1. System Decoupling

Without Kafka, services communicate directly. If Service A sends data to Services B, C, and D, Service A needs to know about all three. Adding Service E means modifying Service A.

With Kafka, Service A publishes events to a topic. Any service that cares about those events subscribes to the topic. Service A has **zero knowledge** of who consumes its data.

```mermaid
graph LR
    subgraph Without Kafka
        A1[Service A] --> B1[Service B]
        A1 --> C1[Service C]
        A1 --> D1[Service D]
    end
```

```mermaid
graph LR
    subgraph With Kafka
        A2[Service A] --> K[Kafka Topic]
        K --> B2[Service B]
        K --> C2[Service C]
        K --> D2[Service D]
        K --> E2[Service E - added later]
    end
```

#### 2. Asynchronous Communication

In synchronous communication, the sender waits for the receiver to process the request. If the receiver is slow or down, the sender is blocked.

Kafka enables **fire-and-forget** communication. The producer sends a message to Kafka and moves on. Consumers process messages at their own pace. This means:

- Producers are never blocked by slow consumers
- Consumers can catch up after downtime by reading from where they left off
- The system handles traffic spikes naturally (Kafka buffers the burst)

#### 3. Event-Driven Architecture

Kafka is the backbone of event-driven systems. Instead of services asking "has anything changed?" (polling), Kafka pushes events to interested consumers the moment something happens. This enables:

- **Real-time reactions**: Process events as they occur
- **Event sourcing**: Store every state change as an immutable event
- **CQRS**: Separate read and write models using event streams

#### 4. Data Integration & ETL

Kafka serves as a central data hub. Data flows from source systems into Kafka topics, and from there, it can be consumed by data warehouses, search indexes, caches, analytics engines -- all independently, all at their own pace.

#### 5. Reliability & Durability

Messages in Kafka are written to disk and replicated across multiple brokers. Even if a broker crashes, no data is lost. Consumers track their own position (offset), so they can resume exactly where they left off after a failure.

---

## Kafka vs Traditional Messaging

### Comparison Table

| Feature | Apache Kafka | RabbitMQ | ActiveMQ |
|---|---|---|---|
| **Model** | Distributed log / Pub-Sub | Message broker (AMQP) | Message broker (JMS) |
| **Message Retention** | Retained for configured period (even after consumption) | Deleted after acknowledgment | Deleted after acknowledgment |
| **Throughput** | Very high (millions/sec) | Moderate (tens of thousands/sec) | Moderate |
| **Ordering** | Guaranteed within a partition | Per-queue ordering | Per-queue ordering |
| **Consumer Model** | Pull-based (consumers poll) | Push-based (broker pushes) | Push and Pull |
| **Replay** | Yes -- consumers can re-read old messages | No -- once consumed, gone | No |
| **Scalability** | Horizontal (add partitions/brokers) | Vertical primarily | Vertical primarily |
| **Protocol** | Custom binary protocol | AMQP, STOMP, MQTT | JMS, AMQP, STOMP |
| **Use Case Sweet Spot** | Event streaming, log aggregation, high-throughput pipelines | Task queues, request-reply, routing | Enterprise JMS applications |

### When to Use What

**Choose Kafka when:**
- You need high throughput (>100K messages/sec)
- You need message replay capability
- You are building event-driven or stream-processing systems
- Multiple consumers need to read the same messages independently
- You need long-term message storage
- You are building data pipelines or ETL systems

**Choose RabbitMQ when:**
- You need complex routing logic (topic exchanges, headers-based routing)
- You are building task/work queues with exactly-once processing
- You need request-reply patterns
- Your throughput requirements are moderate
- You need protocol flexibility (AMQP, MQTT, STOMP)

**Choose ActiveMQ when:**
- You are in a Java/JMS enterprise environment
- You need JMS compliance
- You need support for multiple protocols out of the box
- Your messaging needs are traditional (queues, topics, durable subscribers)

---

## Core Concepts

### Topics

A **topic** is a logical channel or category to which messages are published. Think of it as a named feed or a table in a database (but append-only).

- Topics are identified by a **name** (e.g., `user-signups`, `order-events`, `payment-completed`)
- Topics are **multi-subscriber**: zero, one, or many consumers can read from a topic
- Topics are **append-only**: you can only add messages to the end, never modify or delete individual messages
- Topics have a **retention policy**: messages are kept for a configured time (default 7 days) or size

**Naming conventions** (best practices):
```
<domain>.<entity>.<action>
examples:
  user.account.created
  order.payment.completed
  inventory.stock.updated
```

### Partitions

Each topic is divided into one or more **partitions**. Partitions are the unit of parallelism in Kafka.

```mermaid
graph TD
    T[Topic: order-events] --> P0[Partition 0]
    T --> P1[Partition 1]
    T --> P2[Partition 2]

    P0 --- M0[msg0, msg1, msg2, msg3]
    P1 --- M1[msg0, msg1, msg2]
    P2 --- M2[msg0, msg1, msg2, msg3, msg4]
```

Key properties of partitions:

- **Ordering is guaranteed ONLY within a single partition**, not across partitions
- Each partition is an **ordered, immutable sequence** of messages
- Messages within a partition are assigned a sequential ID called an **offset**
- Partitions are distributed across brokers for load balancing
- The number of partitions determines the **maximum parallelism** for consumers

**How does a message end up in a specific partition?**

1. **With a key**: If the producer specifies a key (e.g., `userId`), Kafka hashes the key and routes to a consistent partition. All messages with the same key go to the same partition, guaranteeing ordering per key.
2. **Without a key**: Kafka uses round-robin (or sticky partitioning in newer versions) to distribute messages evenly.
3. **Custom partitioner**: You can implement your own partitioning logic.

### Offsets

An **offset** is a unique, sequential integer ID assigned to each message within a partition. Offsets start at 0 and increment by 1 for each new message.

```
Partition 0:  | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | ...
Partition 1:  | 0 | 1 | 2 | 3 | 4 | ...
Partition 2:  | 0 | 1 | 2 | ...
```

Important characteristics:
- Offsets are **per-partition** -- Partition 0 offset 3 and Partition 1 offset 3 are completely different messages
- Offsets are **immutable** -- once assigned, they never change
- Offsets **only have meaning within a partition** -- there is no global ordering
- Consumers track their position by storing the **last committed offset** per partition
- Kafka stores consumer offsets in a special internal topic: `__consumer_offsets`

### Brokers

A **broker** is a single Kafka server. It receives messages from producers, assigns offsets, stores messages to disk, and serves them to consumers.

Each broker:
- Is identified by a unique integer **broker ID**
- Stores data for a subset of topic partitions
- Handles **read and write requests** for the partitions it owns
- Can handle hundreds of thousands of reads/writes per second
- Uses an efficient **zero-copy** mechanism to serve data directly from disk to network

When you connect to any broker (called a **bootstrap broker**), you get metadata about the entire cluster, so your client knows which broker holds which partition.

### Cluster

A **cluster** is a group of Kafka brokers working together.

```mermaid
graph TB
    subgraph Kafka Cluster
        B1[Broker 1<br/>Partitions: T1-P0, T2-P1]
        B2[Broker 2<br/>Partitions: T1-P1, T2-P2]
        B3[Broker 3<br/>Partitions: T1-P2, T2-P0]
    end

    P[Producers] --> B1
    P --> B2
    P --> B3

    B1 --> C[Consumers]
    B2 --> C
    B3 --> C
```

Benefits of clustering:
- **Fault tolerance**: If one broker fails, others take over its partitions
- **Scalability**: Add more brokers to distribute the load
- **High availability**: Data is replicated across brokers

A production Kafka cluster typically has **3 or more brokers** (odd numbers are preferred for quorum decisions).

### Producers

A **producer** is a client application that publishes (writes) messages to Kafka topics.

Producers:
- Choose which topic to send messages to
- Optionally specify a **message key** to control partitioning
- Can choose a delivery guarantee level via the `acks` setting:
  - `acks=0`: Fire and forget (fastest, risk of data loss)
  - `acks=1`: Leader acknowledges (balanced)
  - `acks=all` (or `-1`): All in-sync replicas acknowledge (safest, slowest)
- Handle serialization (converting objects to bytes)
- Can batch messages for efficiency
- Include optional **headers** (key-value metadata) on messages

A Kafka message (ProducerRecord) consists of:
```
{
  topic:     "order-events"       // required
  partition: 2                    // optional (auto-assigned if omitted)
  key:       "order-12345"        // optional (used for partitioning)
  value:     "{...order data...}" // required (the actual payload)
  headers:   {source: "api"}      // optional (metadata)
  timestamp: 1711234567890        // optional (auto-set if omitted)
}
```

### Consumers

A **consumer** is a client application that reads (subscribes to) messages from Kafka topics.

Consumers:
- Subscribe to one or more topics
- Read messages in order **within each partition**
- Track their position using **offsets**
- Pull data from Kafka (Kafka does not push -- consumers request data)
- Handle deserialization (converting bytes back to objects)

### Consumer Groups

A **consumer group** is a set of consumers that cooperate to consume messages from a topic. This is one of Kafka's most powerful features.

```mermaid
graph LR
    subgraph Topic: orders - 4 Partitions
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
        P3[Partition 3]
    end

    subgraph Consumer Group A
        C1[Consumer 1]
        C2[Consumer 2]
    end

    P0 --> C1
    P1 --> C1
    P2 --> C2
    P3 --> C2

    subgraph Consumer Group B
        C3[Consumer 3]
    end

    P0 --> C3
    P1 --> C3
    P2 --> C3
    P3 --> C3
```

Key rules:
1. **Each partition is consumed by exactly ONE consumer within a group** -- this guarantees ordering per partition
2. **A consumer can read from multiple partitions** -- if there are more partitions than consumers
3. **If consumers > partitions, some consumers are idle** -- they serve as hot standbys
4. **Different consumer groups are independent** -- each group gets ALL messages (like separate subscriptions)
5. Consumer-to-partition assignment is managed by a **Group Coordinator** (a designated broker)

**Rebalancing** occurs when:
- A new consumer joins the group
- A consumer leaves the group (crash or graceful shutdown)
- New partitions are added to the topic

### Replication Factor & Leaders/Followers

Kafka achieves fault tolerance through **replication**. Each partition can be replicated across multiple brokers.

```mermaid
graph TB
    subgraph "Topic: orders, Partition 0 (Replication Factor = 3)"
        B1["Broker 1<br/><b>LEADER</b><br/>Offset: 0,1,2,3,4"]
        B2["Broker 2<br/>FOLLOWER<br/>Offset: 0,1,2,3,4"]
        B3["Broker 3<br/>FOLLOWER<br/>Offset: 0,1,2,3"]
    end

    B1 -- "replicates to" --> B2
    B1 -- "replicates to" --> B3

    Producer --> B1
    B1 --> Consumer
```

- **Replication Factor**: The number of copies of each partition (e.g., 3 means the data exists on 3 brokers)
- **Leader**: The primary replica that handles ALL reads and writes for a partition
- **Follower**: A passive replica that copies data from the leader
- **ISR (In-Sync Replicas)**: Followers that are up-to-date with the leader. If a leader fails, a new leader is elected from the ISR
- A replication factor of **N** means the system can tolerate **N-1** broker failures without data loss

**Best practice**: Use a replication factor of **3** in production. This gives you tolerance for 1 broker being down for maintenance while still having a safety margin if another fails unexpectedly.

### ZooKeeper vs KRaft

#### ZooKeeper (Legacy Mode)

Historically, Kafka relied on **Apache ZooKeeper** for:
- Electing the controller broker
- Storing cluster metadata (brokers, topics, partitions, replicas)
- Managing broker registration and health
- Storing consumer group offsets (in older versions)

ZooKeeper is a separate distributed coordination service. Running it means managing an additional cluster (typically 3 or 5 ZooKeeper nodes).

#### KRaft (Kafka Raft -- The Future)

Starting with Kafka 3.3 (production-ready), Kafka introduced **KRaft mode**, which eliminates the ZooKeeper dependency entirely.

In KRaft mode:
- Kafka manages its own metadata using a **Raft consensus protocol**
- Some brokers take on the **controller** role (or dedicated controller nodes are used)
- Metadata is stored in an internal Kafka topic (`__cluster_metadata`)
- Startup is faster, scaling is simpler, and there is one fewer system to manage

**KRaft became the default in Kafka 3.6, and ZooKeeper support is being removed in Kafka 4.0.**

In this course, we use **KRaft mode** exclusively (as seen in our `docker-compose.yml`).

```
# From our docker-compose.yml:
KAFKA_PROCESS_ROLES: broker,controller    # <-- This is KRaft mode
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
```

---

## Kafka Ecosystem

Kafka is not just a message broker -- it is an entire **event streaming platform**. Here is the ecosystem:

```mermaid
graph TB
    subgraph Kafka Ecosystem
        Core[Apache Kafka<br/>Core Broker]
        KS[Kafka Streams<br/>Stream Processing Library]
        KC[Kafka Connect<br/>Data Integration]
        SR[Schema Registry<br/>Schema Management]
        KSQL[ksqlDB<br/>SQL on Streams]
        MM[MirrorMaker<br/>Cross-Cluster Replication]
    end

    Sources[Source Systems<br/>DBs, APIs, Files] --> KC
    KC --> Core
    Core --> KS
    Core --> KSQL
    Core --> KC
    KC --> Sinks[Sink Systems<br/>DBs, S3, Elasticsearch]
    Core --> MM
    MM --> Remote[Remote Kafka Cluster]
    SR --- Core
```

### Kafka Streams

A **lightweight Java library** for building stream-processing applications. Unlike Spark Streaming or Flink, Kafka Streams:
- Requires no separate cluster -- it runs inside your application (just a JAR dependency)
- Supports stateful operations (aggregations, joins, windowing)
- Provides exactly-once processing semantics
- Scales by simply running more instances of your application

**Use case**: Real-time fraud detection, live dashboards, data transformations.

### Kafka Connect

A framework for **connecting Kafka with external systems** without writing code. It uses pre-built **connectors**:
- **Source connectors**: Pull data INTO Kafka (e.g., from PostgreSQL, MongoDB, S3, files)
- **Sink connectors**: Push data OUT of Kafka (e.g., to Elasticsearch, HDFS, JDBC databases)

Hundreds of connectors are available on [Confluent Hub](https://www.confluent.io/hub/).

### Schema Registry

A centralized service that stores and manages **schemas** (Avro, Protobuf, JSON Schema) for Kafka messages. It ensures:
- Producers and consumers agree on the data format
- Schema evolution is controlled (backward/forward compatibility)
- Schemas are versioned

### ksqlDB

A **SQL engine for Kafka**. It lets you query streams and tables using familiar SQL syntax:
```sql
CREATE STREAM orders_stream (
    orderId VARCHAR KEY,
    amount DOUBLE,
    customerId VARCHAR
) WITH (KAFKA_TOPIC='orders', VALUE_FORMAT='JSON');

SELECT customerId, SUM(amount) as total
FROM orders_stream
WINDOW TUMBLING (SIZE 1 HOUR)
GROUP BY customerId
EMIT CHANGES;
```

### MirrorMaker 2

A tool for **replicating data between Kafka clusters** -- useful for:
- Disaster recovery (active-passive setup)
- Geo-replication (multi-datacenter deployments)
- Data migration between clusters

---

## Real-World Use Cases

### 1. Log Aggregation
Collect logs from hundreds of application servers into Kafka topics, then route them to Elasticsearch for search, S3 for archival, and a monitoring system for alerting -- all simultaneously.

### 2. Event Sourcing
Store every state change as an immutable event. Instead of updating a database row, append an event. The current state is derived by replaying events. Kafka's immutable, ordered log is a natural fit.

### 3. Stream Processing
Process data in real-time as it arrives: fraud detection (flag suspicious transactions within milliseconds), recommendation engines (update suggestions as users browse), IoT sensor analysis.

### 4. Metrics & Monitoring
Aggregate operational metrics from distributed services. Feed them into time-series databases (InfluxDB, Prometheus) or dashboards (Grafana) in real-time.

### 5. Activity Tracking
Track user actions (page views, clicks, searches) for analytics, A/B testing, and personalization. LinkedIn's original use case.

### 6. Microservice Communication
Use Kafka as the event bus between microservices. Services communicate through events rather than synchronous HTTP calls, improving resilience and decoupling.

### 7. Change Data Capture (CDC)
Capture row-level changes from databases (using Debezium + Kafka Connect) and stream them to downstream systems. Keep search indexes, caches, and data warehouses in sync.

### 8. Data Pipelines & ETL
Replace batch ETL jobs with real-time streaming pipelines. Data flows from source systems through Kafka into data lakes and warehouses continuously.

---

## Kafka Architecture -- Complete Picture

```mermaid
graph TB
    subgraph Producers
        P1[Web App]
        P2[Mobile API]
        P3[IoT Devices]
    end

    subgraph Kafka Cluster - KRaft Mode
        subgraph Broker 1 - Controller
            B1P0["orders P0 (Leader)"]
            B1P1["users P1 (Follower)"]
        end
        subgraph Broker 2
            B2P0["orders P0 (Follower)"]
            B2P1["orders P1 (Leader)"]
            B2P2["users P0 (Leader)"]
        end
        subgraph Broker 3
            B3P0["orders P1 (Follower)"]
            B3P1["users P0 (Follower)"]
            B3P2["users P1 (Leader)"]
        end
    end

    subgraph Consumers
        CG1[Consumer Group: order-service]
        CG2[Consumer Group: analytics]
        CG3[Consumer Group: search-indexer]
    end

    P1 --> B1P0
    P2 --> B2P1
    P3 --> B2P2

    B1P0 --> CG1
    B2P1 --> CG1
    B2P2 --> CG2
    B3P2 --> CG2
    B1P0 --> CG3
    B2P1 --> CG3
```

---

## Further Reading

- [Apache Kafka Official Documentation](https://kafka.apache.org/documentation/)
- [Kafka Quickstart Guide](https://kafka.apache.org/quickstart)
- [Kafka Design Docs](https://kafka.apache.org/documentation/#design)
- [KRaft (KIP-500)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500)
- [Confluent Developer Tutorials](https://developer.confluent.io/)
- [Jay Kreps - "The Log" (Original Blog Post)](https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying)
- [Kafka: The Definitive Guide (Book)](https://www.confluent.io/resources/kafka-the-definitive-guide-v2/)

---

**Next Module**: [Module 02 - Producers Deep Dive](../module-02-producers/) -- We will explore producer configurations, serialization, partitioning strategies, and delivery guarantees in detail.
