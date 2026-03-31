# Module 14 - Real-World Patterns & Best Practices

## Table of Contents

1. [Event-Driven Architecture Patterns](#event-driven-architecture-patterns)
2. [Saga Pattern](#saga-pattern)
3. [Outbox Pattern](#outbox-pattern)
4. [Exactly-Once End-to-End](#exactly-once-end-to-end)
5. [Data Pipeline Patterns](#data-pipeline-patterns)
6. [Multi-Region / Multi-Datacenter](#multi-region--multi-datacenter)
7. [Best Practices](#best-practices)
8. [Further Reading](#further-reading)

---

## Event-Driven Architecture Patterns

Event-driven architecture (EDA) is a software design paradigm where the flow of the program is determined by **events** -- significant changes in state. Kafka is the backbone of modern event-driven systems.

There are four major patterns for using events in distributed systems, each with different trade-offs:

```mermaid
graph TB
    subgraph "Event-Driven Architecture Patterns"
        EN[Event Notification<br/>Lightweight signals]
        ECST[Event-Carried State Transfer<br/>Full state in events]
        ES[Event Sourcing<br/>Events as source of truth]
        CQRS[CQRS<br/>Separate read/write models]
    end

    EN -->|"Simple, low coupling"| USE1["Trigger actions<br/>in other services"]
    ECST -->|"Self-contained events"| USE2["Eliminate synchronous<br/>queries between services"]
    ES -->|"Complete audit trail"| USE3["Rebuild state at any point<br/>Temporal queries"]
    CQRS -->|"Optimized models"| USE4["Independent scaling<br/>of reads and writes"]
```

### 1. Event Notification

The simplest event pattern. A service publishes a **thin event** that something happened, and interested services react.

**Characteristics:**
- Events carry minimal data (just the event type and entity ID)
- Consumers must call back to the producer service to get full details
- Lightweight and simple to implement

**Example:**

```
Producer (Order Service) publishes:
{
  "eventType": "ORDER_CREATED",
  "orderId": "ORD-12345",
  "timestamp": "2024-01-15T10:30:00Z"
}

Consumer (Notification Service) receives the event, then calls:
GET /api/orders/ORD-12345
to get the full order details for sending an email.
```

**Pros:**
- Simple to implement
- Small message size
- Producer does not need to know what consumers need

**Cons:**
- Creates **runtime coupling** -- if the Order Service is down, the Notification Service cannot get order details
- More network calls (event + API call)
- Higher latency for the consumer's processing

### 2. Event-Carried State Transfer

Events carry **all the data** that consumers need. No callback to the source service is required.

**Characteristics:**
- Events are "fat" -- they contain the full entity state or all relevant fields
- Consumers are fully decoupled at runtime
- Consumers can build their own local data stores (materialized views)

**Example:**

```
Producer (Order Service) publishes:
{
  "eventType": "ORDER_CREATED",
  "orderId": "ORD-12345",
  "timestamp": "2024-01-15T10:30:00Z",
  "customerId": "CUST-789",
  "customerName": "Alice Smith",
  "customerEmail": "alice@example.com",
  "items": [
    {"productId": "PROD-1", "name": "Widget", "quantity": 2, "price": 29.99}
  ],
  "totalAmount": 59.98,
  "shippingAddress": {
    "street": "123 Main St",
    "city": "Springfield",
    "state": "IL"
  }
}

Consumer (Notification Service) has ALL the data it needs to send the email.
No API call needed.
```

**Pros:**
- Full runtime decoupling (consumer works even if producer is down)
- Lower latency (no additional API calls)
- Consumers can build optimized local views of the data

**Cons:**
- Larger message size
- Data duplication across consumers
- Potential consistency issues if events are missed
- Producer must anticipate consumer needs

### 3. Event Sourcing

Instead of storing the current state of an entity, you store the **sequence of events** that led to the current state. The current state is derived by replaying events.

```mermaid
graph LR
    subgraph "Traditional (State-Based)"
        DB1[(Database)]
        DB1 -->|"Read current state"| STATE1["Order: ORD-123<br/>Status: SHIPPED<br/>Total: $59.98"]
    end

    subgraph "Event Sourcing"
        ES[(Event Store<br/>Kafka Topic)]
        ES -->|"Replay events"| STATE2["OrderCreated → $59.98<br/>PaymentReceived → paid<br/>ItemShipped → shipped"]
        STATE2 -->|"Derive current state"| STATE3["Order: ORD-123<br/>Status: SHIPPED<br/>Total: $59.98"]
    end
```

**How Event Sourcing works with Kafka:**

1. **Write path:** Every state change is recorded as an event to a Kafka topic (the event store)
2. **Read path:** To get the current state, replay all events for the entity from the beginning
3. **Optimization:** Use **snapshots** (periodic snapshots of the derived state) to avoid replaying the entire history

**Example event stream for an order:**

```
Topic: orders-events, Key: ORD-12345

Offset 0: { "type": "OrderCreated", "orderId": "ORD-12345", "items": [...], "total": 59.98 }
Offset 1: { "type": "PaymentAuthorized", "orderId": "ORD-12345", "paymentId": "PAY-001" }
Offset 2: { "type": "OrderConfirmed", "orderId": "ORD-12345" }
Offset 3: { "type": "ItemPicked", "orderId": "ORD-12345", "warehouseId": "WH-1" }
Offset 4: { "type": "OrderShipped", "orderId": "ORD-12345", "trackingNumber": "TRK-999" }
Offset 5: { "type": "OrderDelivered", "orderId": "ORD-12345", "deliveredAt": "2024-01-20T14:00:00Z" }
```

**To get the current state of ORD-12345:** Read all events with key `ORD-12345` and apply them in order.

**Kafka as an Event Store:**

Kafka can serve as an event store, but with caveats:

| Feature | Traditional Event Store | Kafka |
|---------|----------------------|-------|
| Ordered per entity | Yes (stream per entity) | Yes (by key within partition) |
| Immutable append | Yes | Yes |
| Read from beginning | Yes | Yes (with proper retention) |
| Infinite retention | Yes | Yes (set `retention.ms=-1`) |
| Optimistic concurrency | Yes (expected version) | No (no conditional writes) |
| Entity-level read | Yes (direct lookup) | Requires reading entire partition |

**Pros of Event Sourcing:**
- **Complete audit trail** -- every change is recorded, nothing is lost
- **Temporal queries** -- what was the state at any point in time?
- **Debugging** -- replay events to reproduce bugs
- **Event replay** -- rebuild read models or create new projections by replaying history
- **Decoupling** -- new services can consume the event history to bootstrap their state

**Cons:**
- **Complexity** -- requires different thinking than CRUD
- **Eventual consistency** -- read models may lag behind writes
- **Event schema evolution** -- events are immutable, but their schema evolves over time
- **Storage growth** -- every change creates a new event (snapshots help)

### 4. CQRS (Command Query Responsibility Segregation)

CQRS separates the **write model** (commands) from the **read model** (queries). Each side can be independently optimized.

```mermaid
graph TB
    subgraph "CQRS with Kafka"
        CMD[Commands<br/>Create, Update, Delete] --> WM[Write Model<br/>Domain Logic<br/>Event Generation]
        WM --> KAFKA[Kafka Topic<br/>Events]
        KAFKA --> PROJ[Projection / Materialization]
        PROJ --> RM[(Read Model<br/>Optimized for Queries)]
        QUERY[Queries<br/>Search, List, Detail] --> RM
    end

    subgraph "Example"
        C1["POST /orders<br/>(command)"] --> W1[Order Service<br/>validates & persists]
        W1 --> K1[order-events topic]
        K1 --> P1[Order Search Projector]
        P1 --> R1[(Elasticsearch<br/>order search index)]
        Q1["GET /orders?status=shipped<br/>(query)"] --> R1
    end
```

**Why use CQRS with Kafka?**

1. **Different data shapes:** The write model is normalized (domain entities), while the read model can be denormalized (optimized for specific queries)
2. **Independent scaling:** Scale reads and writes independently (reads are typically 10--100x writes)
3. **Multiple read models:** One event stream can feed multiple read models (Elasticsearch for search, Redis for caching, Postgres for reporting)
4. **Technology freedom:** Write side can use a relational database; read side can use Elasticsearch, MongoDB, or Redis

**CQRS + Event Sourcing is a powerful combination:**
- Events from Event Sourcing flow through Kafka
- Kafka consumers build materialized views (read models)
- Each read model is optimized for its specific query patterns
- Adding a new read model requires replaying events from Kafka (no changes to the write side)

**Trade-offs:**
- **Eventual consistency** between write and read models
- **Increased complexity** (two models to maintain)
- **Debugging difficulty** (the source of truth is the event log, not the read model)

---

## Saga Pattern

In a microservices architecture, a single business transaction often spans multiple services. Since you cannot use a distributed transaction (they are slow, fragile, and break service autonomy), you use a **Saga** -- a sequence of local transactions coordinated through events.

### Choreography-Based Saga

Each service listens for events and reacts by performing its local transaction and publishing the next event. There is **no central coordinator**.

```mermaid
sequenceDiagram
    participant OS as Order Service
    participant PS as Payment Service
    participant IS as Inventory Service
    participant NS as Notification Service

    Note over OS,NS: Happy Path
    OS->>OS: Create Order (PENDING)
    OS->>PS: OrderCreated event
    PS->>PS: Charge Payment
    PS->>IS: PaymentCompleted event
    IS->>IS: Reserve Inventory
    IS->>NS: InventoryReserved event
    IS->>OS: InventoryReserved event
    OS->>OS: Confirm Order (CONFIRMED)
    NS->>NS: Send Confirmation Email

    Note over OS,NS: Failure Path (Payment Fails)
    OS->>OS: Create Order (PENDING)
    OS->>PS: OrderCreated event
    PS->>PS: Payment FAILS
    PS->>OS: PaymentFailed event
    OS->>OS: Cancel Order (CANCELLED)
```

**Pros:**
- Simple -- no orchestrator to build or maintain
- Loose coupling -- services only know about events, not each other
- Each service is fully autonomous

**Cons:**
- Hard to understand the overall flow (logic is scattered across services)
- Difficult to add new steps or change the order
- Cyclic dependencies can emerge
- Harder to handle compensating transactions (rollbacks)

### Orchestration-Based Saga

A central **Saga Orchestrator** coordinates the saga by telling each service what to do and handling failures.

```mermaid
sequenceDiagram
    participant Client
    participant Orch as Saga Orchestrator
    participant OS as Order Service
    participant PS as Payment Service
    participant IS as Inventory Service
    participant NS as Notification Service

    Client->>Orch: Place Order Request

    Note over Orch: Step 1: Create Order
    Orch->>OS: CreateOrder command
    OS-->>Orch: OrderCreated reply

    Note over Orch: Step 2: Process Payment
    Orch->>PS: ProcessPayment command
    PS-->>Orch: PaymentCompleted reply

    Note over Orch: Step 3: Reserve Inventory
    Orch->>IS: ReserveInventory command
    IS-->>Orch: InventoryReserved reply

    Note over Orch: Step 4: Confirm Order
    Orch->>OS: ConfirmOrder command
    OS-->>Orch: OrderConfirmed reply

    Note over Orch: Step 5: Notify Customer
    Orch->>NS: SendNotification command
    NS-->>Orch: NotificationSent reply

    Orch-->>Client: Order Confirmed
```

**Handling failures with compensation:**

```mermaid
sequenceDiagram
    participant Orch as Saga Orchestrator
    participant OS as Order Service
    participant PS as Payment Service
    participant IS as Inventory Service

    Note over Orch: Step 1: Create Order
    Orch->>OS: CreateOrder command
    OS-->>Orch: OrderCreated reply

    Note over Orch: Step 2: Process Payment
    Orch->>PS: ProcessPayment command
    PS-->>Orch: PaymentCompleted reply

    Note over Orch: Step 3: Reserve Inventory
    Orch->>IS: ReserveInventory command
    IS-->>Orch: InventoryReservationFailed reply

    Note over Orch,IS: COMPENSATION: Roll back previous steps
    Orch->>PS: RefundPayment command (compensate Step 2)
    PS-->>Orch: PaymentRefunded reply

    Orch->>OS: CancelOrder command (compensate Step 1)
    OS-->>Orch: OrderCancelled reply
```

**Pros:**
- Centralized logic -- easy to understand the complete flow
- Easy to add steps, change order, or modify compensation logic
- Better observability and monitoring

**Cons:**
- Orchestrator can become a single point of failure (mitigate: make it stateless + Kafka-backed)
- Risk of the orchestrator becoming a "god service"
- Tighter coupling to the orchestrator

### Compensating Transactions

Compensating transactions are the "undo" operations for each saga step. They are essential because saga steps are not wrapped in a distributed transaction.

| Saga Step | Compensating Transaction |
|-----------|-------------------------|
| Create Order | Cancel Order |
| Charge Payment | Refund Payment |
| Reserve Inventory | Release Inventory |
| Ship Order | Recall Shipment / Issue Return |
| Send Notification | Send Cancellation Notification |

**Rules for compensating transactions:**
1. Must be **idempotent** (safe to execute multiple times)
2. Must be **commutative** in their final effect (order of compensation should not matter)
3. Should always succeed (retry until they do)
4. May result in a different state than "never happened" (a refund is not the same as never charging)

---

## Outbox Pattern

### The Dual Write Problem

When a service needs to update its database **and** publish a Kafka event, it faces the **dual write problem**: these are two separate systems with no shared transaction.

```mermaid
graph LR
    subgraph "The Problem: Dual Write"
        SVC[Order Service]
        DB[(Database)]
        KAFKA[Kafka]

        SVC -->|"1. Write to DB<br/>(succeeds)"| DB
        SVC -->|"2. Publish event<br/>(FAILS!)"| KAFKA
    end

    subgraph "Result"
        R1["Database: Order exists"]
        R2["Kafka: No event published"]
        R3["Other services: Don't know<br/>about the order"]
    end
```

**What can go wrong:**
1. DB write succeeds, Kafka publish fails -- order exists in DB but no event is sent
2. Kafka publish succeeds, DB write fails -- event is sent but order does not exist
3. The service crashes between the two operations

### Solution: Transactional Outbox

The **Outbox Pattern** solves dual writes by using a single database transaction for both the business write and the event.

```mermaid
graph LR
    subgraph "Outbox Pattern"
        SVC[Order Service]
        subgraph "Single DB Transaction"
            DB[(Orders Table)]
            OUTBOX[(Outbox Table)]
        end
        PUB[Outbox Publisher<br/>Polling or CDC]
        KAFKA[Kafka]

        SVC -->|"1. Insert order +<br/>Insert outbox event<br/>(same transaction)"| DB
        SVC -->|"1. Same transaction"| OUTBOX
        PUB -->|"2. Read unsent events"| OUTBOX
        PUB -->|"3. Publish to Kafka"| KAFKA
        PUB -->|"4. Mark as sent"| OUTBOX
    end
```

**How it works:**

1. The service writes both the business entity AND an event record to the **outbox table** in the **same database transaction**
2. A separate process (outbox publisher) reads unsent events from the outbox table
3. The publisher sends each event to Kafka
4. After successful Kafka publish, the publisher marks the event as sent (or deletes it)

**Outbox table schema:**

```sql
CREATE TABLE outbox_events (
    id            UUID PRIMARY KEY,
    aggregate_type VARCHAR(255) NOT NULL,   -- e.g., "Order"
    aggregate_id   VARCHAR(255) NOT NULL,   -- e.g., "ORD-12345"
    event_type     VARCHAR(255) NOT NULL,   -- e.g., "OrderCreated"
    payload        TEXT NOT NULL,            -- JSON event data
    created_at     TIMESTAMP NOT NULL,
    published      BOOLEAN DEFAULT FALSE
);
```

### CDC with Debezium for Outbox

**Debezium** is a CDC (Change Data Capture) tool built on Kafka Connect. It watches database transaction logs and publishes changes as Kafka events. It is the **best way** to implement the Outbox Pattern.

```mermaid
graph LR
    subgraph "Debezium Outbox"
        SVC[Order Service]
        DB[(Database)]
        OUTBOX[(Outbox Table)]
        DEB[Debezium<br/>CDC Connector]
        KAFKA[Kafka]

        SVC -->|"1. Write order + outbox<br/>(same tx)"| DB
        SVC -.->|"same tx"| OUTBOX
        DEB -->|"2. Read DB<br/>transaction log"| DB
        DEB -->|"3. Publish event"| KAFKA
    end
```

**Why Debezium is superior to polling:**
- **No polling overhead** -- Debezium reads the database's transaction log (WAL for Postgres, binlog for MySQL), which is a lightweight operation
- **Lower latency** -- events appear in Kafka within milliseconds of being committed
- **Exactly-once semantics** -- Debezium tracks its position in the transaction log
- **No need to mark events as "sent"** -- the transaction log position is the cursor
- **Debezium has a built-in outbox transformation** (`io.debezium.transforms.outbox.EventRouter`) that formats outbox events properly

### Polling Publisher Alternative

If Debezium is not available, a polling publisher is a simpler alternative:

```java
// Pseudocode for polling publisher
@Scheduled(fixedDelay = 100)  // Poll every 100ms
public void publishOutboxEvents() {
    List<OutboxEvent> unsent = outboxRepository.findByPublishedFalse();
    for (OutboxEvent event : unsent) {
        try {
            kafkaTemplate.send(event.getTopic(), event.getKey(), event.getPayload()).get();
            event.setPublished(true);
            outboxRepository.save(event);
        } catch (Exception e) {
            // Will retry on next poll
            log.error("Failed to publish outbox event: {}", event.getId(), e);
        }
    }
}
```

**Trade-offs of polling vs CDC:**

| Aspect | Polling | CDC (Debezium) |
|--------|---------|----------------|
| Latency | 100ms--1s (polling interval) | ~10ms (near real-time) |
| DB load | Periodic queries (can be heavy) | Reads transaction log (lightweight) |
| Complexity | Simple to implement | Requires Debezium + Kafka Connect |
| Reliability | At-least-once (may re-publish) | At-least-once (may re-publish) |
| Scalability | Limited by poll frequency | Scales with DB throughput |

---

## Exactly-Once End-to-End

Achieving exactly-once processing in a distributed system is one of the hardest problems in distributed systems. Kafka provides building blocks that, when combined correctly, achieve end-to-end exactly-once semantics.

### The Three Building Blocks

```mermaid
graph TB
    subgraph "Exactly-Once Building Blocks"
        IP[Idempotent Producer<br/>enable.idempotence=true]
        TP[Transactional Producer<br/>transactional.id=my-tx]
        EOC[Exactly-Once Consumer<br/>read_committed isolation]
    end

    IP --> |"Prevents duplicate<br/>messages from retries"| KAFKA[Kafka Topic]
    TP --> |"Atomic writes to<br/>multiple partitions"| KAFKA
    KAFKA --> EOC
    EOC --> |"Only reads committed<br/>transactional messages"| PROC[Processing]
```

### 1. Idempotent Producer

Prevents duplicates caused by producer retries. When a producer retries a failed send, the broker detects the duplicate (using producer ID + sequence number) and deduplicates it.

```java
Properties props = new Properties();
props.put("enable.idempotence", "true");  // This is all you need
// Automatically sets: acks=all, retries=MAX_INT, max.in.flight=5
```

### 2. Transactional Producer

Allows atomic writes to multiple topic-partitions. Either all messages in the transaction are visible to consumers, or none are.

```java
producer.initTransactions();
try {
    producer.beginTransaction();
    producer.send(new ProducerRecord<>("topic-1", "key1", "value1"));
    producer.send(new ProducerRecord<>("topic-2", "key2", "value2"));
    producer.commitTransaction();
} catch (Exception e) {
    producer.abortTransaction();
}
```

### 3. Exactly-Once Consumer (Read-Process-Write)

The most common exactly-once pattern: read from an input topic, process, write to an output topic -- all atomically.

```mermaid
sequenceDiagram
    participant IT as Input Topic
    participant Consumer
    participant Producer
    participant OT as Output Topic

    Consumer->>IT: poll() (read messages)
    Consumer->>Consumer: Process messages
    Producer->>Producer: beginTransaction()
    Producer->>OT: send(output records)
    Producer->>IT: sendOffsetsToTransaction(consumer offsets)
    Producer->>Producer: commitTransaction()

    Note over IT,OT: Input offsets and output records<br/>are committed atomically
```

```java
// Read-process-write with exactly-once
consumer.subscribe(List.of("input-topic"));
producer.initTransactions();

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

    producer.beginTransaction();
    try {
        for (ConsumerRecord<String, String> record : records) {
            // Process and produce output
            String result = process(record.value());
            producer.send(new ProducerRecord<>("output-topic", record.key(), result));
        }

        // Commit consumer offsets as part of the transaction
        producer.sendOffsetsToTransaction(
            getOffsetsToCommit(records),
            consumer.groupMetadata()
        );

        producer.commitTransaction();
    } catch (Exception e) {
        producer.abortTransaction();
    }
}
```

### Deduplication Strategies

Even with Kafka's exactly-once support, some scenarios require application-level deduplication:

1. **Idempotency key in the message:** Include a unique ID in every message. Consumers track processed IDs (in a database or cache) and skip duplicates.

2. **Database upsert:** Use `INSERT ... ON CONFLICT UPDATE` so that processing the same message twice produces the same result.

3. **Version/timestamp check:** Include a version or timestamp in messages. Consumers only apply changes if the version is newer than what they have.

4. **Idempotent operations:** Design business logic to be naturally idempotent (e.g., "set balance to $100" instead of "add $10 to balance").

---

## Data Pipeline Patterns

### ETL vs ELT with Kafka

**ETL (Extract, Transform, Load):**
- Extract data from sources
- Transform data in a processing layer (Kafka Streams, Flink)
- Load transformed data into the destination

**ELT (Extract, Load, Transform):**
- Extract data from sources
- Load raw data into a data lake/warehouse
- Transform data inside the destination (SQL, dbt)

```mermaid
graph LR
    subgraph "ETL with Kafka"
        SRC1[MySQL] -->|Debezium| K1[Kafka<br/>Raw Topic]
        K1 -->|Kafka Streams| K2[Kafka<br/>Transformed Topic]
        K2 -->|Sink Connector| DEST1[Elasticsearch]
    end

    subgraph "ELT with Kafka"
        SRC2[PostgreSQL] -->|Debezium| K3[Kafka<br/>Raw Topic]
        K3 -->|S3 Sink| S3[S3 Data Lake]
        S3 -->|dbt / Spark| DW[Data Warehouse]
    end
```

### Lambda Architecture

Combines batch and real-time processing. Historical data is processed in batch (for accuracy), while recent data is processed in real-time (for low latency).

```mermaid
graph TB
    SRC[Data Sources] --> KAFKA[Kafka]

    KAFKA --> BATCH[Batch Layer<br/>Spark / Hadoop]
    KAFKA --> SPEED[Speed Layer<br/>Kafka Streams / Flink]

    BATCH --> BVIEW[(Batch Views<br/>HDFS / S3)]
    SPEED --> RTVIEW[(Real-time Views<br/>Redis / Elasticsearch)]

    BVIEW --> SERVE[Serving Layer<br/>Merge batch + real-time]
    RTVIEW --> SERVE

    SERVE --> APP[Applications / Dashboards]
```

**Pros:** Accurate (batch reprocessing corrects errors), low latency (speed layer)
**Cons:** Two codepaths to maintain, complexity, potential inconsistencies between layers

### Kappa Architecture (Kafka-Native)

The Kappa Architecture eliminates the batch layer. **Everything is a stream.** If you need to reprocess, you replay the stream from the beginning.

```mermaid
graph LR
    SRC[Data Sources] --> KAFKA[Kafka<br/>Immutable Log<br/>retention.ms=-1]

    KAFKA --> STREAM[Stream Processing<br/>Kafka Streams / Flink<br/>Version N]

    STREAM --> VIEW[(Materialized Views<br/>Database / Cache)]

    VIEW --> APP[Applications]

    KAFKA -.->|"Reprocess: Deploy<br/>Version N+1,<br/>replay from offset 0"| STREAM2[Stream Processing<br/>Version N+1]
    STREAM2 -.-> VIEW2[(New Views)]
```

**How Kappa works:**
1. All data enters through Kafka (single source of truth)
2. Stream processors consume events and build materialized views
3. To reprocess data (new logic, bug fix), deploy a new version of the processor reading from the beginning of the topic
4. Once the new processor catches up, switch traffic to the new views and retire the old ones

**Pros:**
- Single codebase (no batch + speed duplication)
- Simpler architecture
- Kafka as the single source of truth

**Cons:**
- Requires Kafka to retain all data (or at least enough for reprocessing)
- Replay can be slow for very large datasets
- Not all processing is naturally expressed as streaming

**When to choose Kappa over Lambda:**
- When your data fits naturally into a streaming model
- When you can afford to retain sufficient data in Kafka
- When you want simplicity over theoretical accuracy
- When your streaming framework (Kafka Streams, Flink) supports the transformations you need

---

## Multi-Region / Multi-Datacenter

### MirrorMaker 2

MirrorMaker 2 (MM2) is Kafka's built-in tool for replicating data between Kafka clusters. It is built on Kafka Connect and supports:

- Topic replication (with automatic topic renaming)
- Consumer group offset sync
- ACL replication
- Configuration replication

```mermaid
graph LR
    subgraph "US-East Cluster"
        UE_B1[Broker 1]
        UE_B2[Broker 2]
        UE_B3[Broker 3]
        UE_T[orders topic]
    end

    subgraph "EU-West Cluster"
        EW_B1[Broker 1]
        EW_B2[Broker 2]
        EW_B3[Broker 3]
        EW_T[us-east.orders topic]
    end

    MM2[MirrorMaker 2<br/>Kafka Connect Cluster]

    UE_T -->|Consume| MM2
    MM2 -->|Produce| EW_T
```

**Topic renaming:** MM2 prefixes replicated topics with the source cluster alias. `orders` in `us-east` becomes `us-east.orders` in `eu-west`. This prevents naming collisions and makes the origin clear.

### Active-Active vs Active-Passive

```mermaid
graph TB
    subgraph "Active-Passive"
        AP_A[Active Cluster<br/>US-East<br/>All reads + writes]
        AP_P[Passive Cluster<br/>EU-West<br/>Standby only]
        AP_A -->|"MM2 replication"| AP_P
        AP_P -.->|"Failover only"| AP_USERS[Users]
        AP_A -->|"Normal traffic"| AP_USERS
    end

    subgraph "Active-Active"
        AA_A[Cluster A<br/>US-East<br/>Reads + writes]
        AA_B[Cluster B<br/>EU-West<br/>Reads + writes]
        AA_A <-->|"MM2 bidirectional"| AA_B
        AA_USERS_US[US Users] --> AA_A
        AA_USERS_EU[EU Users] --> AA_B
    end
```

**Active-Passive:**
- One cluster handles all traffic; the other is a hot standby
- Simpler to manage (no conflict resolution)
- Failover requires switching all clients to the standby
- Data loss = replication lag at the time of failure (RPO = replication lag)

**Active-Active:**
- Both clusters serve traffic (typically geographically split)
- Requires careful topic design to avoid conflicts (e.g., region-specific topics or conflict-free writes)
- Lower latency for users (write to the nearest cluster)
- More complex (bidirectional replication, conflict handling)

### Cluster Linking (Confluent)

Confluent's **Cluster Linking** is a more efficient alternative to MirrorMaker 2, available in Confluent Platform and Confluent Cloud. It:
- Creates "mirror topics" that are byte-for-byte replicas
- Preserves offsets (same offsets in source and mirror)
- Lower latency than MM2 (direct broker-to-broker replication)
- Supports consumer offset sync

---

## Best Practices

### 1. Topic Naming Conventions

A consistent naming convention makes topics discoverable and manageable.

**Recommended format:**

```
<domain>.<entity>.<event-type>

Examples:
  orders.order.created
  orders.order.shipped
  payments.payment.completed
  inventory.stock.updated
  notifications.email.sent
```

**Alternative format (environment-aware):**

```
<environment>.<domain>.<entity>.<event-type>

Examples:
  prod.orders.order.created
  staging.orders.order.created
```

**Rules:**
- Use lowercase with dots (`.`) as separators
- Avoid special characters (except dots and hyphens)
- Include the domain/team owning the topic
- Be specific about the event type (not just "orders.events")
- Avoid encoding partition count or other infrastructure details in the name

### 2. Partition Count Selection

Partitions determine parallelism. Choosing the right number is important because you **can increase partitions but cannot decrease them**.

**Guidelines:**

| Scenario | Partition Count | Rationale |
|----------|----------------|-----------|
| Low-throughput topic (< 1 MB/s) | 3--6 | Enough for basic parallelism |
| Medium-throughput (1--10 MB/s) | 6--12 | Match expected consumer count |
| High-throughput (> 10 MB/s) | 12--30+ | Based on throughput / per-partition throughput |
| Ordering required (per key) | Based on cardinality | At least as many partitions as consumers |

**Formula:** `partitions = max(throughput_target / per_partition_throughput, max_consumer_count)`

**Start small, scale up.** It is easier to add partitions than to deal with too many.

### 3. Replication Factor Guidelines

| Environment | Replication Factor | min.insync.replicas |
|------------|-------------------|---------------------|
| Development | 1 | 1 |
| Staging | 2 | 1 |
| Production | 3 | 2 |
| Critical/Financial | 3 | 2 |

**Never use RF=1 in production.** A single broker failure will cause data loss.

**RF=3, min.insync.replicas=2** is the standard production configuration. It tolerates one broker failure while maintaining write availability.

### 4. Message Size Considerations

| Size | Recommendation |
|------|---------------|
| < 1 KB | Ideal. Kafka is optimized for small messages. |
| 1--10 KB | Normal. Most application events fall here. |
| 10--100 KB | Acceptable. Consider compression. |
| 100 KB--1 MB | Use compression. Consider claim-check pattern. |
| > 1 MB | Use the **claim-check pattern**: store the payload in S3/blob storage, put only a reference in Kafka. |

**Claim-check pattern:**

```mermaid
graph LR
    PROD[Producer] -->|"1. Upload large payload"| S3[S3 / Blob Storage]
    PROD -->|"2. Publish reference"| KAFKA[Kafka]

    KAFKA -->|"3. Consume reference"| CONS[Consumer]
    CONS -->|"4. Download payload"| S3
```

```json
// Kafka message (small reference)
{
  "eventType": "DocumentUploaded",
  "documentId": "DOC-12345",
  "payloadRef": "s3://my-bucket/documents/DOC-12345.pdf",
  "payloadSize": 15728640,
  "contentType": "application/pdf"
}
```

### 5. Key Design

The message key determines partition assignment. Choosing the right key is critical for ordering and load distribution.

**Null keys:** Messages are distributed round-robin across partitions. Use when:
- Ordering does not matter
- You want maximum parallelism and even distribution

**Entity ID keys:** Use the entity's natural ID (orderId, userId, etc.). Use when:
- You need ordering per entity (all events for the same order go to the same partition)
- You need per-entity processing guarantees

**Composite keys:** Combine multiple fields. Example: `tenantId:userId`. Use when:
- You need ordering within a sub-context
- You want tenant-level isolation with user-level ordering

**Beware of hot partitions:** If one key value dominates (e.g., a large customer), its partition becomes a hot spot. Consider:
- Adding a random suffix for extremely high-cardinality keys
- Using a different key that distributes more evenly
- Monitoring partition size distribution

### 6. Consumer Group Naming

```
<application-name>-<environment>-<purpose>

Examples:
  order-service-prod-process-orders
  analytics-prod-build-daily-report
  notification-staging-send-emails
```

**Rules:**
- Include the application name (who owns this consumer group)
- Include the environment (avoid accidentally consuming production data from staging)
- Include the purpose (what this consumer group does)
- Make it unique across the organization

### 7. Error Handling Strategy

```mermaid
graph TD
    MSG[Incoming Message] --> PROC{Process<br/>Message}

    PROC -->|Success| COMMIT[Commit Offset]
    PROC -->|Transient Error<br/>Network, timeout| RETRY{Retry<br/>Count < Max?}

    RETRY -->|Yes| BACKOFF[Exponential Backoff<br/>Wait & Retry]
    BACKOFF --> PROC

    RETRY -->|No, max retries exceeded| DLT[Dead Letter Topic]
    PROC -->|Poison Pill<br/>Deserialization error,<br/>invalid data| DLT

    DLT --> ALERT[Alert Operations]
    DLT --> MANUAL[Manual Review /<br/>Automated Repair]
    MANUAL --> REPROCESS[Reprocess from DLT<br/>after fixing]
```

**Dead Letter Topic (DLT) pattern:**
- Messages that cannot be processed after retries are sent to a DLT
- DLT naming: `<original-topic>.DLT` or `<original-topic>.dead-letter`
- Monitor DLT message count (should be near zero)
- Implement tooling to inspect and reprocess DLT messages

### 8. Testing Kafka Applications

#### Embedded Kafka (Spring Boot)

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"test-topic"})
class MyKafkaTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void testProduceAndConsume() {
        kafkaTemplate.send("test-topic", "key", "value");
        // Assert consumption...
    }
}
```

#### Testcontainers

```java
@SpringBootTest
@Testcontainers
class MyKafkaIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0")
    );

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Test
    void testEndToEnd() {
        // Full integration test with real Kafka
    }
}
```

**When to use which:**

| Approach | Speed | Realism | Use Case |
|----------|-------|---------|----------|
| Mock/Spy | Fastest | Low | Unit tests for business logic |
| EmbeddedKafka | Fast | Medium | Integration tests within Spring |
| Testcontainers | Slower | High | End-to-end tests, CI/CD pipeline |

---

## Further Reading

- [Event Sourcing - Martin Fowler](https://martinfowler.com/eaaDev/EventSourcing.html)
- [CQRS - Martin Fowler](https://martinfowler.com/bliki/CQRS.html)
- [Saga Pattern - Microservices.io](https://microservices.io/patterns/data/saga.html)
- [Transactional Outbox - Microservices.io](https://microservices.io/patterns/data/transactional-outbox.html)
- [Debezium Outbox Pattern](https://debezium.io/documentation/reference/transformations/outbox-event-router.html)
- [Kafka Exactly-Once Semantics - Confluent Blog](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)
- [Turning the Database Inside Out - Martin Kleppmann](https://www.confluent.io/blog/turning-the-database-inside-out-with-apache-kafka-samza/)
- [MirrorMaker 2 - Apache Kafka Documentation](https://kafka.apache.org/documentation/#georeplication)
- [Kappa Architecture - Jay Kreps](https://www.oreilly.com/radar/questioning-the-lambda-architecture/)
