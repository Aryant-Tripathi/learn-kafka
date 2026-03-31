# Module 14 - Real-World Patterns: Implementation Guide

## Table of Contents

1. [Project Structure](#project-structure)
2. [Event Sourcing Example](#event-sourcing-example)
3. [Outbox Pattern Implementation](#outbox-pattern-implementation)
4. [Saga Orchestration Example](#saga-orchestration-example)
5. [Testing with EmbeddedKafka](#testing-with-embeddedkafka)
6. [Testcontainers Setup](#testcontainers-setup)

---

## Project Structure

```
module-14-real-world-patterns/
├── pom.xml
├── EXPLANATION.md
├── IMPLEMENTATION.md
├── QUESTIONS.md
└── src/
    ├── main/
    │   ├── java/com/kafka/patterns/
    │   │   ├── PatternsApplication.java
    │   │   ├── eventsourcing/
    │   │   │   ├── Event.java
    │   │   │   ├── OrderEvent.java
    │   │   │   ├── EventStore.java
    │   │   │   └── OrderAggregate.java
    │   │   ├── outbox/
    │   │   │   ├── OutboxEvent.java
    │   │   │   ├── OutboxRepository.java
    │   │   │   ├── OutboxPublisher.java
    │   │   │   └── OrderService.java
    │   │   ├── saga/
    │   │   │   ├── SagaOrchestrator.java
    │   │   │   └── OrderSagaStep.java
    │   │   └── controller/
    │   │       └── PatternsController.java
    │   └── resources/
    │       └── application.yml
    └── test/
        └── java/com/kafka/patterns/
            └── (test classes)
```

### Application Flow

```mermaid
graph TB
    subgraph "REST API"
        CTRL[PatternsController]
    end

    subgraph "Event Sourcing"
        ES_STORE[EventStore<br/>Kafka-backed]
        ES_AGG[OrderAggregate<br/>Rebuilds from events]
    end

    subgraph "Outbox Pattern"
        OB_SVC[OrderService<br/>DB + Outbox write]
        OB_TBL[(Outbox Table<br/>H2 Database)]
        OB_PUB[OutboxPublisher<br/>Polls & publishes]
    end

    subgraph "Saga"
        SAGA[SagaOrchestrator]
        STEP[OrderSagaStep]
    end

    subgraph "Kafka"
        T1[order-events topic]
        T2[outbox-events topic]
        T3[saga-commands topic]
        T4[saga-replies topic]
    end

    CTRL --> ES_STORE
    CTRL --> OB_SVC
    CTRL --> SAGA

    ES_STORE --> T1
    T1 --> ES_AGG

    OB_SVC --> OB_TBL
    OB_PUB --> OB_TBL
    OB_PUB --> T2

    SAGA --> T3
    T4 --> SAGA
    STEP --> T3
    STEP --> T4
```

---

## Event Sourcing Example

Event sourcing stores every state change as an immutable event. The current state is derived by replaying all events for an entity.

### Event Flow

```mermaid
sequenceDiagram
    participant API as REST Controller
    participant Store as EventStore
    participant Kafka as Kafka (order-events)
    participant Agg as OrderAggregate

    API->>Store: appendEvent(OrderCreated)
    Store->>Kafka: send(key=orderId, value=event)
    Store-->>API: Event stored

    API->>Store: appendEvent(PaymentReceived)
    Store->>Kafka: send(key=orderId, value=event)
    Store-->>API: Event stored

    API->>Agg: loadAggregate(orderId)
    Agg->>Kafka: consume all events for orderId
    Agg->>Agg: Apply OrderCreated
    Agg->>Agg: Apply PaymentReceived
    Agg-->>API: Current state: PAID
```

### Event.java - Base Event Class

The `Event` base class represents any domain event. It contains common fields shared by all event types.

```java
// Located at: src/main/java/com/kafka/patterns/eventsourcing/Event.java

/**
 * Key design decisions:
 * - aggregateId: Used as the Kafka message key (ensures ordering per entity)
 * - eventType: Discriminator for polymorphic deserialization
 * - version: Enables optimistic concurrency and ordering verification
 * - timestamp: When the event occurred (not when it was stored)
 */
```

### OrderEvent.java - Order Event Types

Contains concrete event classes for order lifecycle events. Each event captures only the data that changed, not the full entity state.

```java
// Located at: src/main/java/com/kafka/patterns/eventsourcing/OrderEvent.java

/**
 * Event types:
 * - OrderCreatedEvent: Captures order creation (customerId, items, total)
 * - PaymentReceivedEvent: Captures payment (paymentId, amount)
 * - OrderShippedEvent: Captures shipment (trackingNumber)
 * - OrderCancelledEvent: Captures cancellation (reason)
 *
 * These are intentionally simple. In production, each event would
 * be a separate class file with schema evolution support (e.g., Avro).
 */
```

### EventStore.java - Kafka-Based Event Store

The event store uses Kafka as its storage backend. Events are appended to a topic keyed by aggregate ID, ensuring all events for the same entity are in the same partition (and thus ordered).

```java
// Located at: src/main/java/com/kafka/patterns/eventsourcing/EventStore.java

/**
 * Design notes:
 * - Uses KafkaTemplate to produce events
 * - Events are serialized as JSON
 * - The message key is the aggregateId (partition co-location)
 * - For reading: uses a KafkaConsumer to scan the topic for events
 *   matching a given aggregateId
 *
 * Limitations vs a production event store:
 * - No optimistic concurrency (Kafka doesn't support conditional writes)
 * - Reading requires scanning the partition (not indexed by aggregateId)
 * - In production, use a database as the primary event store with
 *   Kafka as the publication channel (via outbox pattern)
 */
```

### OrderAggregate.java - Aggregate Rebuilt from Events

The aggregate takes a list of events and applies them one by one to reconstruct the current state.

```java
// Located at: src/main/java/com/kafka/patterns/eventsourcing/OrderAggregate.java

/**
 * The aggregate:
 * 1. Starts with an empty state
 * 2. Iterates through events in order
 * 3. Each event modifies the state via an "apply" method
 * 4. After all events are applied, the aggregate represents current state
 *
 * This is the "left fold" pattern:
 *   currentState = events.foldLeft(emptyState, (state, event) -> apply(state, event))
 */
```

---

## Outbox Pattern Implementation

### Outbox Flow

```mermaid
sequenceDiagram
    participant API as REST Controller
    participant SVC as OrderService
    participant DB as H2 Database
    participant PUB as OutboxPublisher
    participant Kafka as Kafka

    API->>SVC: createOrder(request)

    Note over SVC,DB: Single Transaction
    SVC->>DB: INSERT INTO orders (...)
    SVC->>DB: INSERT INTO outbox_events (...)
    DB-->>SVC: Transaction committed

    SVC-->>API: Order created (ID: ORD-123)

    loop Every 100ms
        PUB->>DB: SELECT * FROM outbox_events WHERE published = false
        DB-->>PUB: [OutboxEvent{id=1, ...}]
        PUB->>Kafka: send(topic, key, payload)
        Kafka-->>PUB: Ack
        PUB->>DB: UPDATE outbox_events SET published = true WHERE id = 1
    end
```

### OutboxEvent.java - JPA Entity

The outbox table stores events that need to be published to Kafka. It is written in the same transaction as the business operation.

```java
// Located at: src/main/java/com/kafka/patterns/outbox/OutboxEvent.java

/**
 * JPA Entity mapping to the outbox_events table.
 *
 * Fields:
 * - id: UUID primary key
 * - aggregateType: e.g., "Order" (used to determine the Kafka topic)
 * - aggregateId: e.g., "ORD-123" (used as the Kafka message key)
 * - eventType: e.g., "OrderCreated" (included in the event payload)
 * - payload: JSON string containing the full event data
 * - createdAt: When the event was created
 * - published: Whether the event has been sent to Kafka
 *
 * The published flag is the simplest approach. In production with
 * high throughput, consider deleting published events or using
 * Debezium CDC instead of polling.
 */
```

### OutboxRepository.java - JPA Repository

```java
// Located at: src/main/java/com/kafka/patterns/outbox/OutboxRepository.java

/**
 * Spring Data JPA repository for OutboxEvent.
 * Key query: findByPublishedFalseOrderByCreatedAtAsc()
 * - Returns unpublished events in creation order
 * - Ordering by createdAt ensures events are published in the
 *   order they were created
 */
```

### OutboxPublisher.java - Polling Publisher

Polls the outbox table and publishes events to Kafka.

```java
// Located at: src/main/java/com/kafka/patterns/outbox/OutboxPublisher.java

/**
 * Key design decisions:
 *
 * 1. Polling interval: 100ms (configurable)
 *    - Trade-off between latency and database load
 *    - For lower latency, use Debezium CDC instead
 *
 * 2. Synchronous Kafka send: Uses .get() to wait for ack
 *    - Ensures we don't mark as published until Kafka confirms
 *    - Slower than async, but necessary for correctness
 *
 * 3. One event at a time: Simple but not optimal
 *    - In production, batch events for higher throughput
 *
 * 4. Idempotency: If the publisher crashes after Kafka ack but
 *    before marking as published, the event will be re-published
 *    on restart. Consumers must handle duplicates!
 */
```

### OrderService.java - Business Service with Outbox

```java
// Located at: src/main/java/com/kafka/patterns/outbox/OrderService.java

/**
 * Demonstrates the outbox pattern:
 *
 * @Transactional ensures that:
 *   1. The order is saved to the orders table
 *   2. The outbox event is saved to the outbox_events table
 *   ... in a SINGLE database transaction.
 *
 * If either write fails, both are rolled back.
 * The OutboxPublisher will later pick up the outbox event and
 * publish it to Kafka.
 *
 * This guarantees: if the order exists in the DB, the event
 * WILL be published to Kafka (eventually).
 */
```

---

## Saga Orchestration Example

### Saga Flow

```mermaid
stateDiagram-v2
    [*] --> STARTED: Start Saga

    STARTED --> CREATING_ORDER: Send CreateOrder
    CREATING_ORDER --> ORDER_CREATED: OrderCreated reply
    CREATING_ORDER --> COMPENSATING: CreateOrder failed

    ORDER_CREATED --> PROCESSING_PAYMENT: Send ProcessPayment
    PROCESSING_PAYMENT --> PAYMENT_COMPLETED: PaymentCompleted reply
    PROCESSING_PAYMENT --> COMPENSATING: Payment failed

    PAYMENT_COMPLETED --> RESERVING_INVENTORY: Send ReserveInventory
    RESERVING_INVENTORY --> COMPLETED: InventoryReserved reply
    RESERVING_INVENTORY --> COMPENSATING: Reservation failed

    COMPENSATING --> COMPENSATED: All compensations done
    COMPENSATED --> [*]
    COMPLETED --> [*]
```

### OrderSagaStep.java - Step Interface

```java
// Located at: src/main/java/com/kafka/patterns/saga/OrderSagaStep.java

/**
 * Each saga step defines:
 * 1. execute() - The forward action (e.g., "charge payment")
 * 2. compensate() - The rollback action (e.g., "refund payment")
 * 3. getStepName() - Human-readable name for logging
 *
 * Steps MUST be:
 * - Idempotent: Safe to execute multiple times
 * - Compensatable: Each step has a defined undo operation
 *
 * In this example, steps are simplified to local method calls.
 * In a real system, each step would send a command to another
 * service via Kafka and wait for a reply event.
 */
```

### SagaOrchestrator.java - Saga Coordinator

```java
// Located at: src/main/java/com/kafka/patterns/saga/SagaOrchestrator.java

/**
 * Simplified saga orchestrator that demonstrates the pattern.
 *
 * Execution flow:
 * 1. Execute steps in order: Step1 -> Step2 -> Step3
 * 2. If any step fails, compensate all previously completed steps
 *    in reverse order: Compensate(Step2) -> Compensate(Step1)
 *
 * In a production system:
 * - The orchestrator would be backed by a state machine
 * - Each step would involve sending a Kafka command message
 *   and waiting for a reply on a separate topic
 * - Saga state would be persisted (Kafka topic or database)
 *   to survive orchestrator restarts
 * - Timeouts would be implemented for each step
 *
 * Kafka topics involved:
 * - saga-commands: Commands sent by orchestrator to services
 * - saga-replies: Replies sent by services back to orchestrator
 */
```

### Saga with Kafka (Production Architecture)

```mermaid
graph TB
    subgraph "Saga Orchestrator"
        ORCH[Orchestrator<br/>State Machine]
        STATE[(Saga State<br/>Topic/DB)]
    end

    subgraph "Kafka Topics"
        CMD_ORDER[order-commands]
        CMD_PAYMENT[payment-commands]
        CMD_INVENTORY[inventory-commands]
        REPLY[saga-replies]
    end

    subgraph "Services"
        ORDER_SVC[Order Service]
        PAYMENT_SVC[Payment Service]
        INVENTORY_SVC[Inventory Service]
    end

    ORCH -->|CreateOrder| CMD_ORDER
    ORCH -->|ProcessPayment| CMD_PAYMENT
    ORCH -->|ReserveInventory| CMD_INVENTORY

    CMD_ORDER --> ORDER_SVC
    CMD_PAYMENT --> PAYMENT_SVC
    CMD_INVENTORY --> INVENTORY_SVC

    ORDER_SVC -->|OrderCreated/Failed| REPLY
    PAYMENT_SVC -->|PaymentCompleted/Failed| REPLY
    INVENTORY_SVC -->|InventoryReserved/Failed| REPLY

    REPLY --> ORCH
    ORCH <--> STATE
```

---

## Testing with EmbeddedKafka

### What is EmbeddedKafka?

Spring Kafka provides `@EmbeddedKafka` which starts an in-process Kafka broker for testing. No Docker required.

### Test Architecture

```mermaid
graph TB
    subgraph "Test JVM"
        TEST[Test Class<br/>@SpringBootTest<br/>@EmbeddedKafka]
        EMB[Embedded Kafka Broker<br/>In-Process]
        APP[Application Context<br/>KafkaTemplate<br/>KafkaListener]
    end

    TEST -->|"1. Send message"| APP
    APP -->|"2. Produce"| EMB
    EMB -->|"3. Consume"| APP
    TEST -->|"4. Assert"| APP
```

### Example Test Structure

```java
/**
 * Testing a Kafka producer + consumer with EmbeddedKafka:
 *
 * @EmbeddedKafka(
 *     partitions = 1,
 *     topics = {"test-orders"},
 *     brokerProperties = {
 *         "listeners=PLAINTEXT://localhost:9092",
 *         "port=9092"
 *     }
 * )
 * @SpringBootTest
 * class OrderEventTest {
 *
 *     @Autowired
 *     private KafkaTemplate<String, String> kafkaTemplate;
 *
 *     @Autowired
 *     private EmbeddedKafkaBroker embeddedKafkaBroker;
 *
 *     @Test
 *     void shouldProduceAndConsumeOrderEvent() {
 *         // 1. Send a message
 *         kafkaTemplate.send("test-orders", "ORD-1", "{...}").get();
 *
 *         // 2. Set up a consumer to verify
 *         Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
 *             "test-group", "true", embeddedKafkaBroker);
 *         ConsumerFactory<String, String> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
 *         Consumer<String, String> consumer = cf.createConsumer();
 *         embeddedKafkaBroker.consumeFromAnEmbeddedTopic(consumer, "test-orders");
 *
 *         // 3. Poll and assert
 *         ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(consumer);
 *         assertThat(records.count()).isEqualTo(1);
 *         assertThat(records.iterator().next().key()).isEqualTo("ORD-1");
 *
 *         consumer.close();
 *     }
 * }
 */
```

**Pros of EmbeddedKafka:**
- Fast startup (~2-3 seconds)
- No Docker dependency
- Good for unit-level Kafka tests

**Cons:**
- In-process broker may behave slightly differently than a real broker
- Limited configuration options
- Cannot test multi-broker scenarios

---

## Testcontainers Setup

### What are Testcontainers?

Testcontainers spins up real Docker containers for integration testing. You get a real Kafka broker running in Docker.

### Testcontainers Architecture

```mermaid
graph TB
    subgraph "Test JVM"
        TEST[Test Class<br/>@SpringBootTest<br/>@Testcontainers]
        APP[Application Context]
    end

    subgraph "Docker"
        KC[KafkaContainer<br/>Real Kafka Broker]
        ZK[Embedded ZooKeeper<br/>or KRaft]
    end

    TEST -->|"@DynamicPropertySource<br/>bootstrap-servers"| APP
    APP <-->|"Produce / Consume"| KC
    KC --> ZK
```

### Example Testcontainers Setup

```java
/**
 * @SpringBootTest
 * @Testcontainers
 * class OrderIntegrationTest {
 *
 *     @Container
 *     static KafkaContainer kafka = new KafkaContainer(
 *         DockerImageName.parse("confluentinc/cp-kafka:7.6.0")
 *     );
 *
 *     @DynamicPropertySource
 *     static void kafkaProperties(DynamicPropertyRegistry registry) {
 *         registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
 *     }
 *
 *     @Autowired
 *     private OrderService orderService;
 *
 *     @Test
 *     void shouldCreateOrderAndPublishEvent() {
 *         // Create an order (triggers outbox pattern)
 *         OrderResponse response = orderService.createOrder(
 *             new OrderRequest("CUST-1", List.of(new Item("PROD-1", 2, 29.99)))
 *         );
 *
 *         // Verify the order was created
 *         assertThat(response.getOrderId()).isNotNull();
 *
 *         // Wait for outbox publisher to publish to Kafka
 *         await().atMost(5, SECONDS).untilAsserted(() -> {
 *             // Verify event was published to Kafka
 *             ConsumerRecords<String, String> records = consumeFromTopic("outbox-events");
 *             assertThat(records.count()).isGreaterThan(0);
 *         });
 *     }
 * }
 *
 * Dependencies needed in pom.xml:
 * - org.testcontainers:kafka (Testcontainers Kafka module)
 * - org.testcontainers:junit-jupiter (JUnit 5 support)
 */
```

### When to Use Which Testing Approach

```mermaid
graph TD
    Q1{What are you testing?}

    Q1 -->|Business logic only| MOCK[Use Mocks<br/>Mockito / MockBean<br/>Fastest]
    Q1 -->|Kafka serialization /<br/>deserialization| EMB[EmbeddedKafka<br/>Fast, in-process]
    Q1 -->|Producer + Consumer<br/>integration| EMB
    Q1 -->|Full end-to-end<br/>with real Kafka| TC[Testcontainers<br/>Real Docker containers]
    Q1 -->|Multi-service<br/>integration| TC
    Q1 -->|Schema Registry<br/>integration| TC

    MOCK --> FAST["~50ms per test"]
    EMB --> MED["~2-3s startup"]
    TC --> SLOW["~10-30s startup"]
```

### Testing Best Practices

| Practice | Rationale |
|----------|-----------|
| Use unique topic names per test | Prevents test interference |
| Set `auto.offset.reset=earliest` | Ensures consumer reads from beginning |
| Use `@DirtiesContext` sparingly | Slow; prefer test isolation via topics |
| Set short timeouts in tests | Fail fast rather than hanging |
| Clean up consumers in `@AfterEach` | Prevent resource leaks |
| Use `ConsumerRecordMetadata` for assertions | Verify partition, offset, timestamp |
| Test error scenarios | Dead letter topics, serialization errors |
