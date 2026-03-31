# Module 14 - Real-World Patterns & Best Practices: Questions

## Table of Contents

1. [Conceptual Questions](#conceptual-questions)
2. [Hands-On Exercises](#hands-on-exercises)
3. [Challenge / Design Problems](#challenge--design-problems)

---

## Conceptual Questions

### Question 1: Event Notification vs Event-Carried State Transfer

**Q:** Your team is building a notification service that sends emails when orders are created. The Order Service publishes events to Kafka. Compare the trade-offs of using Event Notification (thin events) vs Event-Carried State Transfer (fat events). Which would you recommend and why?

<details>
<summary>Answer</summary>

**Event Notification (thin event):**
```json
{ "eventType": "ORDER_CREATED", "orderId": "ORD-123" }
```
- Notification Service receives the event, then calls `GET /api/orders/ORD-123` to get order details (customer name, items, total) for the email.
- **Pro:** Small message size. Order Service does not need to know what the Notification Service needs.
- **Con:** Runtime coupling. If the Order Service is down, emails cannot be sent. Additional latency for the API call. More network traffic.

**Event-Carried State Transfer (fat event):**
```json
{
  "eventType": "ORDER_CREATED",
  "orderId": "ORD-123",
  "customerName": "Alice",
  "customerEmail": "alice@example.com",
  "items": [{"name": "Widget", "qty": 2}],
  "total": 59.98
}
```
- Notification Service has all data needed to compose and send the email.
- **Pro:** No runtime dependency on Order Service. Lower latency. Works even if Order Service is down.
- **Con:** Larger messages. Notification Service may receive data it does not need. If the email template changes to include new fields, the Order Service must update the event schema.

**Recommendation:** For a notification service, **Event-Carried State Transfer** is better because:
1. Email sending should be reliable and decoupled -- it should work even if the Order Service has an outage
2. Email composition needs specific data fields (customer name, items, totals) that are known and stable
3. The additional message size (a few KB) is negligible compared to the reliability benefit
4. Sending an email is a fire-and-forget operation; latency from an API callback is wasteful

However, if the notification service needs a large amount of data or frequently changing fields, a hybrid approach works: include essential fields in the event and allow optional enrichment from a local cache.

</details>

---

### Question 2: Event Sourcing Trade-offs

**Q:** Your team is considering event sourcing for an order management system. The current design uses a traditional CRUD database. List three specific technical challenges of adopting event sourcing with Kafka and how you would address each.

<details>
<summary>Answer</summary>

**Challenge 1: Rebuilding aggregate state is slow for entities with many events**

An order that has gone through hundreds of state changes (created, items added, items removed, address changed, payment attempts, etc.) would require replaying hundreds of events to get the current state.

**Solution:** Use **snapshots**. Periodically save the current state as a snapshot event. When loading an aggregate, start from the latest snapshot and only replay events after the snapshot.
```
Events: [E1, E2, ..., E100, SNAPSHOT@100, E101, E102, E103]
Loading: Read SNAPSHOT@100, then apply E101, E102, E103 (only 3 events instead of 103)
```

**Challenge 2: Schema evolution of events**

Events are immutable -- you cannot change an event that has been published. But the structure of events evolves over time (new fields, removed fields, renamed fields).

**Solution:** Use a schema registry (Avro/Protobuf) with backward/forward compatibility rules. Alternatively, include a version field in events and write upcasters that transform old event versions to the current version during replay. Never delete or modify fields -- only add new optional fields.

**Challenge 3: Kafka lacks conditional writes (optimistic concurrency)**

In a traditional event store, you can say "append this event only if the current version is N." This prevents concurrent writes from corrupting the aggregate. Kafka does not support conditional writes.

**Solution:** Three approaches:
1. **Partition-level ordering:** Since all events for an entity go to the same partition, and partitions have a single writer at a time, ordering is guaranteed. Use a single consumer per partition for processing.
2. **External version check:** Use a database to track the current version of each aggregate. Check the version before appending to Kafka. This introduces a dual-write problem (solvable with the outbox pattern).
3. **Accept eventual consistency:** For many use cases, strict versioning is not required. If two concurrent updates both succeed, the last writer wins. The event history accurately records both writes.

</details>

---

### Question 3: Outbox Pattern Failure Modes

**Q:** In the outbox pattern with a polling publisher, describe what happens in each of these failure scenarios: (a) The application crashes after writing to the database but before the outbox publisher runs. (b) The outbox publisher crashes after publishing to Kafka but before marking the event as published. (c) The database goes down while the outbox publisher is running.

<details>
<summary>Answer</summary>

**(a) Application crashes after DB write, before publisher runs:**

- The order AND the outbox event are both committed to the database (same transaction)
- When the outbox publisher runs next (possibly after application restart), it will find the unpublished outbox event and publish it to Kafka
- **Result:** No data loss. The event will be published, just with a delay. The system is **self-healing**.

**(b) Publisher crashes after Kafka publish, before marking as published:**

- The event has been successfully published to Kafka
- The outbox table still shows `published = false`
- When the publisher restarts, it will re-read the event and publish it again to Kafka
- **Result:** The event is **published twice** to Kafka. This is the at-least-once guarantee of the outbox pattern. **Consumers must be idempotent** (e.g., use the event ID for deduplication).

**(c) Database goes down while publisher is running:**

- The publisher cannot read from the outbox table
- It will keep retrying (with backoff) until the database is available
- No events are published during the outage
- Once the database recovers, the publisher resumes and publishes all pending events
- **Result:** Event publication is delayed but no events are lost. The delay equals the database downtime. If the database is permanently lost, events are lost only if they were not yet published to Kafka.

**Key insight:** The outbox pattern guarantees **at-least-once delivery** to Kafka. It cannot guarantee exactly-once without additional deduplication on the consumer side. This is why idempotent consumers are essential.

</details>

---

### Question 4: Choreography vs Orchestration Saga

**Q:** You need to implement a saga for an e-commerce checkout that involves: (1) Create Order, (2) Reserve Inventory, (3) Process Payment, (4) Ship Order. Under what circumstances would you choose choreography over orchestration, and vice versa?

<details>
<summary>Answer</summary>

**Choose Choreography when:**
- The saga has few steps (2-3) and the flow is linear
- The services are owned by different teams who want full autonomy
- You want maximum decoupling between services
- The compensation logic is simple
- You are already heavily event-driven and adding an orchestrator would add complexity

**Choose Orchestration when:**
- The saga has many steps (4+) -- as in this case
- The flow has branches, conditions, or parallel steps
- You need to easily understand and modify the complete flow
- Compensation logic is complex (e.g., partial compensations, conditional rollbacks)
- You need centralized monitoring and observability of saga state
- Multiple sagas share steps or have dependencies

**For this specific checkout saga:** **Orchestration** is strongly recommended because:

1. **4 steps is complex enough** that choreography would scatter the logic across 4 services, making it hard to trace and debug
2. **The compensation chain is non-trivial:** If shipping fails, you need to refund payment AND release inventory AND cancel the order -- in the right order
3. **Conditional logic:** If payment fails, you do not need to compensate shipping (it never happened)
4. **Monitoring:** With orchestration, you can easily see "saga XYZ is stuck at step 3 of 4"
5. **Adding steps:** If you later add a "fraud check" step, you modify only the orchestrator

The orchestrator can be implemented as a Kafka Streams application or a simple consumer that reads from a `saga-replies` topic and writes commands to service-specific command topics.

</details>

---

### Question 5: CQRS Consistency

**Q:** In a CQRS system with Kafka, a user creates an order via the command side. The command succeeds and the user is redirected to an order confirmation page that reads from the query side. But the order is not there yet (the read model has not been updated). How do you handle this?

<details>
<summary>Answer</summary>

This is the classic **"read your own writes"** problem in eventually consistent systems. Several solutions exist:

**1. Synchronous read-after-write with polling:**
After the command succeeds, the UI polls the read model with a short timeout (e.g., 2 seconds). In most cases, Kafka propagation is fast enough (< 100ms) that the read model is updated before the poll.

```javascript
async function createOrder(orderData) {
    const orderId = await postCommand('/orders', orderData);
    // Poll until the read model has the order
    const order = await pollUntilAvailable(`/orders/${orderId}`, 2000);
    return order;
}
```

**2. Return the write model result directly:**
The command handler returns the created order's data in the command response. The UI shows this data immediately, without reading from the query side. The query side catches up asynchronously.

**3. Causal consistency token:**
The command returns a token (e.g., the Kafka offset). The query includes this token. The query service waits until it has consumed up to that offset before responding.

**4. Route read-after-write to the write model:**
For the specific case of "just created" entities, read directly from the write-side database. Switch to the read model for subsequent queries.

**5. Optimistic UI:**
The frontend assumes success after the command completes and renders the order immediately using the data from the command request. If the command later fails (rare), show an error. This is the approach used by many modern SPAs.

**Recommended approach:** Combine #2 (return write result) with #5 (optimistic UI). The user sees the order immediately. The read model catches up within milliseconds for subsequent views.

</details>

---

### Question 6: Kappa vs Lambda Architecture

**Q:** A data team is building an analytics platform. They currently use nightly batch jobs to compute metrics. They want to add real-time dashboards. Should they adopt Lambda or Kappa architecture? What factors would influence this decision?

<details>
<summary>Answer</summary>

**Factors favoring Kappa (stream-only):**

1. **The batch processing logic can be expressed as streaming logic.** If the nightly jobs compute aggregations (sums, counts, averages), these can be expressed as Kafka Streams KTables or windowed aggregations.
2. **Kafka retains enough history for reprocessing.** If they can set `retention.ms=-1` or retain enough data to recompute from scratch, Kappa works.
3. **Team prefers simplicity.** One codebase (streaming) is easier to maintain than two (batch + streaming).
4. **Latency requirements are uniform.** If all metrics need real-time or near-real-time, a single streaming pipeline is simpler.

**Factors favoring Lambda (batch + stream):**

1. **Some computations require global context.** Certain analytics (e.g., "top 10 products of all time") are hard to express efficiently as streaming operations over unbounded data.
2. **Data corrections are needed.** Batch reprocessing can correct errors by re-running over the complete dataset. Streaming corrections require replaying the entire stream.
3. **Different technology stacks for batch and stream.** If the batch layer uses Spark SQL and the streaming layer uses Kafka Streams, the Lambda architecture formalizes this separation.
4. **Regulatory requirements for batch-verified results.** Some industries require batch-computed official numbers with streaming as "provisional."

**Recommendation for this scenario:** Start with **Kappa** because:
- They are adding real-time dashboards -- the streaming layer is the new requirement
- The nightly batch jobs can likely be replaced with Kafka Streams windowed aggregations
- Kappa eliminates the need to maintain two codepaths that must produce consistent results
- If certain batch-only computations are needed, they can be modeled as micro-batch (tumbling windows) in the streaming layer

**Migrate incrementally:** Convert one batch job at a time to a streaming job, verify results match, then retire the batch job.

</details>

---

### Question 7: Topic Naming and Key Design

**Q:** An order service publishes events for: order creation, order updates, order cancellation, and order completion. The payment service needs all events for a given order in sequence. The analytics service needs all cancellation events across all orders. Design the topic structure and key strategy.

<details>
<summary>Answer</summary>

**Option A: Single topic (recommended)**

```
Topic: orders.order.events
Key: orderId (e.g., "ORD-12345")
```

Each event includes a `type` field: `CREATED`, `UPDATED`, `CANCELLED`, `COMPLETED`.

- **Payment service:** Subscribes to `orders.order.events`, processes all events, uses the key to correlate events for the same order. Ordering is guaranteed per key (per partition).
- **Analytics service:** Subscribes to `orders.order.events`, filters for `type=CANCELLED` in the consumer. Discards other events.

**Why this works:**
- All events for the same order are in the same partition (keyed by orderId) -- ordering is guaranteed for the payment service
- Single topic is simple to manage
- The analytics service filters in-memory, which is fast

**Option B: Separate topics per event type (not recommended for this case)**

```
Topics:
  orders.order.created
  orders.order.updated
  orders.order.cancelled
  orders.order.completed
Key: orderId
```

- **Payment service problem:** Must subscribe to all 4 topics. Events across different topics have NO ordering guarantee. An `UPDATED` event from `orders.order.updated` could be consumed before the `CREATED` event from `orders.order.created`. This breaks the payment service's requirement for sequential processing.
- **Analytics service:** Subscribes only to `orders.order.cancelled`. No filtering needed.

**Why this does not work well:** Cross-topic ordering cannot be guaranteed. The payment service would need complex logic to buffer and reorder events.

**Recommendation:** Use **Option A** (single topic). The minor overhead of filtering on the analytics side is vastly outweighed by the simplicity and ordering guarantees.

**Key design:**
- Key = `orderId` (not null, not composite)
- This ensures all events for one order are in the same partition
- Partition count: based on expected order throughput and consumer parallelism

</details>

---

### Question 8: Dead Letter Topic Design

**Q:** Your consumer encounters three types of errors: (a) transient network timeouts to a downstream API, (b) deserialization errors (corrupt messages), (c) business logic validation failures (e.g., negative order amount). How should each be handled?

<details>
<summary>Answer</summary>

Each error type requires a different strategy:

**(a) Transient network timeouts -- RETRY**
- These are temporary and will likely succeed on retry
- Implement **exponential backoff retry** (e.g., 100ms, 200ms, 400ms, 800ms, up to max 10 retries)
- If all retries are exhausted, send to the dead letter topic
- Do NOT send to DLT immediately -- most transient errors resolve within a few retries

**(b) Deserialization errors -- DEAD LETTER immediately**
- A corrupt or incompatible message will never be processable by this consumer
- Retrying is pointless and wastes resources
- Send directly to the dead letter topic with the original raw bytes and an error description
- Alert the operations team -- this may indicate a producer bug or schema incompatibility

**(c) Business logic validation failures -- DEAD LETTER with business context**
- A negative order amount is a data quality issue, not a transient error
- Retrying will produce the same failure
- Send to a **separate** dead letter topic (e.g., `orders.events.validation-failures`) with the original message and the validation error details
- This allows the business team to review and fix the data upstream

**Implementation:**

```
Main topic: orders.events
  │
  ├─ Success → commit offset
  │
  ├─ Transient error → retry with backoff (max 10 retries)
  │     └─ Retries exhausted → orders.events.DLT
  │
  ├─ Deserialization error → orders.events.DLT (immediate)
  │
  └─ Validation error → orders.events.validation-failures (immediate)
```

**DLT message format:**
```json
{
  "originalTopic": "orders.events",
  "originalPartition": 2,
  "originalOffset": 15234,
  "originalKey": "ORD-12345",
  "originalValue": "{...original message...}",
  "errorType": "DESERIALIZATION_ERROR",
  "errorMessage": "Unknown schema ID 42",
  "failedAt": "2024-01-15T10:30:00Z",
  "retryCount": 0,
  "consumerGroup": "payment-processor"
}
```

</details>

---

### Question 9: MirrorMaker 2 Topic Naming

**Q:** You have two Kafka clusters: `us-east` and `eu-west`. MirrorMaker 2 replicates topics bidirectionally. A producer in `us-east` writes to `orders`. A producer in `eu-west` writes to `orders`. What topics exist in each cluster after replication? How do consumers in each region access their local and remote data?

<details>
<summary>Answer</summary>

**After bidirectional MM2 replication:**

**US-East cluster has:**
- `orders` -- locally produced orders (from US producers)
- `eu-west.orders` -- replicated from EU-West cluster

**EU-West cluster has:**
- `orders` -- locally produced orders (from EU producers)
- `us-east.orders` -- replicated from US-East cluster

**MM2 topic naming prevents infinite replication loops:** MM2 only replicates topics that do not have a remote cluster prefix. So `us-east.orders` in EU-West will NOT be replicated back to US-East (because it already has the prefix). This is critical for preventing infinite replication cycles.

**Consumer access patterns:**

- **US consumer needing only US orders:** Consume from `orders` in US-East
- **US consumer needing all global orders:** Consume from both `orders` AND `eu-west.orders` in US-East (subscribe to pattern `.*orders`)
- **EU consumer needing only EU orders:** Consume from `orders` in EU-West
- **EU consumer needing all global orders:** Consume from both `orders` AND `us-east.orders` in EU-West

**Important considerations:**
- Messages in `eu-west.orders` have different offsets than in the original `orders` topic in EU-West
- Consumer group offsets are NOT automatically translated (MM2 has offset sync, but it is approximate)
- Timestamps are preserved, so time-based operations work correctly
- There is inherent replication lag between clusters (typically 100ms--5s depending on network)

</details>

---

### Question 10: Partition Count and Key Design

**Q:** You have a multi-tenant SaaS platform. One tenant (Tenant A) generates 80% of all events, while the remaining 100 tenants generate 20%. You use `tenantId` as the Kafka message key. What problem will you encounter, and how would you solve it?

<details>
<summary>Answer</summary>

**The problem: Hot partition**

Since `tenantId` is the message key, all messages for Tenant A go to the same partition. With 80% of traffic going to one partition:
- That partition's broker is overloaded while others are idle
- The consumer assigned to that partition is overwhelmed
- Other consumers are underutilized
- Throughput is limited by a single partition's capacity

**Solutions:**

**1. Composite key with sub-partitioning:**
```
Key: tenantId + "-" + (sequenceNumber % N)
Example: "TENANT-A-0", "TENANT-A-1", ..., "TENANT-A-9"
```
This spreads Tenant A's messages across N partitions. The trade-off is that per-tenant ordering is lost (messages are now spread across partitions).

**2. Custom partitioner:**
```java
public class TenantAwarePartitioner implements Partitioner {
    public int partition(String topic, Object key, ...) {
        String tenantId = (String) key;
        if (isLargeTenant(tenantId)) {
            // Large tenants get a dedicated range of partitions
            return hash(key + UUID.randomUUID()) % LARGE_TENANT_PARTITIONS;
        } else {
            // Small tenants share the remaining partitions
            return (hash(tenantId) % SMALL_TENANT_PARTITIONS) + LARGE_TENANT_PARTITIONS;
        }
    }
}
```

**3. Separate topics per large tenant:**
```
Topics:
  events.tenant-a  (dedicated topic for the large tenant)
  events.default   (shared topic for all other tenants)
```
This provides full isolation. Tenant A's topic can have more partitions.

**4. If ordering per tenant is not required:** Use null keys for Tenant A's messages. The default partitioner will distribute them round-robin across all partitions.

**Recommended approach:** If per-tenant ordering is not required, use solution #1 (composite key). If per-tenant ordering is required, use solution #3 (separate topic for the large tenant) because it provides both ordering and load isolation.

</details>

---

## Hands-On Exercises

### Exercise 1: Implement Event Sourcing

**Objective:** Build a simple event-sourced order system.

**Steps:**

1. Run the module-14 application:
   ```bash
   cd module-14-real-world-patterns
   mvn spring-boot:run
   ```

2. Create an order using the REST API:
   ```bash
   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders \
     -H "Content-Type: application/json" \
     -d '{"customerId": "CUST-1", "items": [{"productId": "PROD-1", "quantity": 2, "price": 29.99}]}'
   ```

3. Add more events to the order:
   ```bash
   # Simulate payment
   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders/{orderId}/payment \
     -H "Content-Type: application/json" \
     -d '{"paymentId": "PAY-001", "amount": 59.98}'

   # Simulate shipment
   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders/{orderId}/ship \
     -H "Content-Type: application/json" \
     -d '{"trackingNumber": "TRK-999"}'
   ```

4. Rebuild the aggregate from events:
   ```bash
   curl http://localhost:8080/api/patterns/event-sourcing/orders/{orderId}
   ```

5. Verify that the aggregate state matches the sequence of events.

6. Use Kafka UI to inspect the `order-events` topic and see all events for the order.

---

### Exercise 2: Implement the Outbox Pattern

**Objective:** See the outbox pattern in action with H2 database and Kafka.

**Steps:**

1. Create an order through the outbox-based endpoint:
   ```bash
   curl -X POST http://localhost:8080/api/patterns/outbox/orders \
     -H "Content-Type: application/json" \
     -d '{"customerId": "CUST-1", "productName": "Widget", "amount": 59.98}'
   ```

2. Check the H2 console (http://localhost:8080/h2-console) to see:
   - The order in the `orders` table
   - The outbox event in the `outbox_events` table

3. Observe the outbox publisher logs -- it should pick up the event and publish to Kafka within 100ms.

4. Verify the event in Kafka UI on the `outbox-events` topic.

5. Simulate a failure: temporarily stop Kafka and create another order. Observe that:
   - The order is saved to the database
   - The outbox event is created (published=false)
   - When Kafka restarts, the publisher catches up and publishes the event

---

### Exercise 3: Run the Saga Orchestrator

**Objective:** Observe a saga executing steps and handling failures.

**Steps:**

1. Trigger a saga for a successful order:
   ```bash
   curl -X POST http://localhost:8080/api/patterns/saga/orders \
     -H "Content-Type: application/json" \
     -d '{"orderId": "ORD-1", "customerId": "CUST-1", "amount": 59.98}'
   ```

2. Observe the logs showing each saga step executing in sequence.

3. Trigger a saga that will fail (use a special amount that triggers failure):
   ```bash
   curl -X POST http://localhost:8080/api/patterns/saga/orders \
     -H "Content-Type: application/json" \
     -d '{"orderId": "ORD-2", "customerId": "CUST-1", "amount": -1}'
   ```

4. Observe the logs showing:
   - Steps executing until the failure point
   - Compensation steps executing in reverse order

---

### Exercise 4: Write a Kafka Integration Test

**Objective:** Write a test using EmbeddedKafka.

**Steps:**

1. Create a test class in `src/test/java/com/kafka/patterns/`
2. Annotate with `@SpringBootTest` and `@EmbeddedKafka`
3. Write a test that:
   - Sends a message to a test topic
   - Consumes the message
   - Asserts the key and value are correct
4. Write a test for the event store:
   - Append 3 events to the event store
   - Load all events for the aggregate
   - Verify all 3 events are returned in order

---

### Exercise 5: Design a Dead Letter Topic Consumer

**Objective:** Build a DLT consumer that logs and stores failed messages.

**Steps:**

1. Create a consumer that reads from a dead letter topic
2. For each message, extract:
   - The original topic, partition, offset
   - The error reason
   - The original message content
3. Store the information in a database table
4. Create a REST endpoint to view dead letter messages
5. Create a REST endpoint to retry a dead letter message (re-publish to the original topic)

---

## Challenge / Design Problems

### Challenge 1: Design an Event-Sourced Banking System

**Scenario:** Design a banking system using event sourcing with Kafka. The system must support:
- Account creation
- Deposits and withdrawals
- Balance inquiries (must be consistent -- no overdrafts!)
- Transfer between accounts
- Transaction history

**Constraints:**
- Kafka is the event store
- Exactly-once semantics required (no double-debits)
- Must handle 10,000 transactions per second
- 99.99% availability

**Tasks:**
1. Define the event types (at least 6)
2. Define the aggregate (Account) and how events are applied
3. Design the topic structure (how many topics, what keys)
4. Explain how you would prevent overdrafts given that Kafka does not support conditional writes
5. Design the transfer saga (debit source + credit destination)
6. Explain how you would handle the scenario where the debit succeeds but the credit fails
7. Draw the architecture diagram (services, topics, databases)

<details>
<summary>Hints</summary>

- For preventing overdrafts: You cannot do conditional writes in Kafka. Consider using a database for the command side (balance validation) and Kafka for event propagation (outbox pattern).
- For transfers: This is a two-step saga. Debit and credit are separate events. The saga orchestrator must handle the case where credit fails after debit succeeds (compensating transaction: refund the debit).
- For 10K TPS: Partition by accountId. Ensure enough partitions for parallelism. Each partition handles a subset of accounts sequentially.

</details>

---

### Challenge 2: Design the Outbox Pattern for a Microservices Platform

**Scenario:** You have 5 microservices, each with its own database:
- Order Service (PostgreSQL)
- Payment Service (PostgreSQL)
- Inventory Service (MySQL)
- Notification Service (MongoDB)
- Analytics Service (no database, reads from Kafka)

Each service needs to publish events to Kafka reliably. Design the outbox pattern for this platform.

**Tasks:**
1. Should each service implement its own outbox, or should there be a shared outbox infrastructure?
2. For each database type (PostgreSQL, MySQL, MongoDB), explain how the outbox pattern would be implemented (polling vs CDC, tools available)
3. Design the outbox event schema (what fields are needed)
4. How would you handle event ordering across services? (e.g., an OrderCreated event must be published before a PaymentProcessed event)
5. What monitoring and alerting would you set up for the outbox pipeline?
6. How would you handle schema evolution of outbox events?

<details>
<summary>Hints</summary>

- PostgreSQL: Use Debezium with the WAL (Write-Ahead Log). Debezium has excellent PostgreSQL support.
- MySQL: Use Debezium with the binlog. Similar approach.
- MongoDB: Use Debezium with the oplog (operations log). Alternatively, use MongoDB change streams.
- Cross-service ordering: You generally cannot guarantee ordering across different services. Design consumers to handle out-of-order events (e.g., if PaymentProcessed arrives before OrderCreated, buffer it or look up the order from the Order Service).

</details>

---

### Challenge 3: Design a Multi-Region E-Commerce Platform

**Scenario:** An e-commerce company operates in 3 regions: US, EU, and APAC. Each region has its own Kafka cluster. The company needs:

- Local writes (users write to the nearest cluster for low latency)
- Global reads (any user can see any order from any region)
- Order processing must happen in the region where the order was placed
- Analytics must aggregate data from all regions

**Tasks:**
1. Design the multi-region Kafka architecture (draw diagram with clusters, MirrorMaker, topics)
2. How do you handle the topic naming to avoid conflicts and infinite replication loops?
3. A customer in the US places an order, then travels to the EU and wants to check the order status. How does this work?
4. How do you handle inventory that is global (a product can be shipped from any region)?
5. Design the analytics pipeline that aggregates data from all 3 regions
6. What is the RPO (Recovery Point Objective) if an entire region goes down? How would you minimize it?

<details>
<summary>Hints</summary>

- Use MirrorMaker 2 for replication with automatic topic renaming (us.orders, eu.orders, apac.orders)
- For global reads: each region has its local orders topic AND replicated topics from other regions
- For global inventory: this is the hardest part. Consider a single "inventory authority" region or use CRDTs (Conflict-Free Replicated Data Types) for inventory counts
- RPO = replication lag between regions. Typical MM2 lag is 100ms-5s depending on network

</details>

---

### Challenge 4: Design a Real-Time Fraud Detection System

**Scenario:** Design a fraud detection system using Kafka that:
- Processes payment events in real-time (< 100ms decision latency)
- Checks against historical patterns (last 30 days of transactions per user)
- Uses ML model scores (model is updated daily)
- Must not block legitimate payments (false positive rate < 0.1%)
- Must catch at least 95% of fraudulent payments

**Tasks:**
1. Design the event flow (payment event -> enrichment -> scoring -> decision)
2. What Kafka topics are needed?
3. How do you load 30 days of historical transaction data per user for real-time scoring? (Hint: think about KTables, state stores, or external databases)
4. How do you update the ML model without downtime?
5. What happens if the fraud detection service is slow or down? Do you block all payments or let them through?
6. Design the alerting and monitoring for the fraud system

<details>
<summary>Hints</summary>

- Use Kafka Streams with a state store (RocksDB) to maintain per-user transaction history
- ML model can be served via a sidecar or embedded in the Kafka Streams application
- Use a circuit breaker pattern: if fraud service is slow, let payments through (prefer false negatives over blocking all commerce) and flag them for async review
- Consider a two-phase approach: fast heuristic rules (< 10ms) + slower ML scoring (< 100ms) in parallel

</details>

---

### Challenge 5: Migrate a Monolith to Event-Driven Microservices

**Scenario:** You have a monolithic Java application with a single PostgreSQL database. The application handles:
- User management
- Product catalog
- Order management
- Payment processing
- Inventory management
- Notification sending

The database has 50+ tables with complex foreign key relationships. You need to migrate to an event-driven microservices architecture using Kafka.

**Tasks:**
1. Design the migration strategy (big bang vs strangler fig pattern)
2. Which domain would you extract first and why?
3. How do you handle the database? Split it or keep it shared initially?
4. Design the Kafka topic structure for the first extracted service
5. How do you keep the monolith and the new service in sync during the migration period?
6. What is the rollback plan if the migration fails?
7. Create a timeline (in phases) for the complete migration, estimating effort for each phase

<details>
<summary>Hints</summary>

- Use the Strangler Fig pattern: extract one service at a time while the monolith continues to run
- Start with the Notification service -- it has the fewest dependencies and is easy to verify
- Use Debezium CDC on the monolith's database to capture changes and publish them to Kafka
- During migration, both the monolith and the new service may process the same data; use the outbox pattern to ensure consistency
- Keep the shared database until multiple services are extracted, then split per service

</details>
