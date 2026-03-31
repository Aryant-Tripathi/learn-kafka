# Module 07 - Kafka Streams: Questions

## Conceptual Questions

### Q1: KStream vs KTable
**What is the fundamental difference between a KStream and a KTable? Give a real-world example where you would use each.**

<details>
<summary>Answer</summary>

A **KStream** is an event stream where each record is an independent, immutable event. All records are preserved. A **KTable** is a changelog stream where each record is an update -- only the latest value per key is retained.

- **KStream example**: Click events -- each click is a separate event you want to count, analyze, or store. Even if user-1 clicks twice, both clicks matter.
- **KTable example**: User profiles -- you only care about the current profile for each user. When user-1 updates their email, the old record is logically replaced.

When you read a topic as a KStream and the same key appears twice with values "A" and "B", you get two records. When you read it as a KTable, you get one record with value "B" (the latest).
</details>

### Q2: Co-partitioning
**What is co-partitioning and why is it required for joins? What happens if two topics are not co-partitioned?**

<details>
<summary>Answer</summary>

Co-partitioning means two topics have: (1) the same number of partitions, and (2) records with the same key land in the same partition number on both topics (same partitioner).

It is required because Kafka Streams assigns the same partition numbers from both topics to the same task. If partition 0 of topic-A has key "user-1" but partition 2 of topic-B has key "user-1", the task processing partition 0 will never see the matching record from topic-B.

If topics are not co-partitioned, you must repartition one or both sides using `selectKey()` + `repartition()` (or `through()`). The exception is GlobalKTable joins, which do not require co-partitioning because the entire table is replicated on every instance.
</details>

### Q3: State Stores and Fault Tolerance
**How does Kafka Streams achieve fault tolerance for state stores? What happens when a task is reassigned to a different instance?**

<details>
<summary>Answer</summary>

Every state store is backed by a **changelog topic** in Kafka. Each state mutation (put/delete) is also written to this changelog topic. The changelog topic uses log compaction, so it retains the latest value per key.

When a task is reassigned (due to rebalance or failure), the new instance restores the state store by replaying the changelog topic from the beginning (or from the latest snapshot). This ensures the state is identical to what it was on the previous instance.

To reduce restoration time, you can configure **standby replicas** (`num.standby.replicas`), which maintain warm copies of state stores on other instances.
</details>

### Q4: Exactly-Once Semantics
**How does Kafka Streams achieve exactly-once processing? What is the performance trade-off?**

<details>
<summary>Answer</summary>

Kafka Streams achieves EOS by wrapping read-process-write cycles in **Kafka transactions**. In a single atomic transaction, it:
1. Reads from input topics
2. Processes and updates state stores
3. Writes to output topics, commits consumer offsets, and writes to changelog topics

If any step fails, the entire transaction is aborted. No partial results are visible to downstream consumers.

The trade-off is **higher latency and lower throughput** because: transactions require additional round-trips to the transaction coordinator, and downstream consumers reading with `read_committed` isolation must wait for transactions to complete. For latency-sensitive applications where at-least-once is acceptable, skipping EOS improves performance.
</details>

### Q5: Repartitioning
**When does Kafka Streams create repartition topics? Why are they necessary?**

<details>
<summary>Answer</summary>

Repartition topics are created when a **key-changing operation** (map, selectKey, groupBy with a new key) is followed by a **key-dependent operation** (join, aggregation, groupByKey).

They are necessary because after changing the key, the data is no longer correctly partitioned -- records that should be in the same partition (for correct grouping/joining) might be scattered. The repartition topic acts as an intermediate topic where records are re-written with the new key so Kafka's partitioner places them in the correct partition.

This is why `mapValues` is preferred over `map` when you only need to change the value -- it avoids unnecessary repartitioning.
</details>

### Q6: Windowing Types
**Explain the four windowing types in Kafka Streams. When would you use each?**

<details>
<summary>Answer</summary>

1. **Tumbling windows**: Fixed-size, non-overlapping, no gaps. Every record falls into exactly one window. Use for regular, discrete time buckets (e.g., "count events per minute").

2. **Hopping windows**: Fixed-size, overlapping. Advance by a specified interval smaller than the window size. A record may fall into multiple windows. Use when you need smooth, moving averages (e.g., "10-minute window advancing every 1 minute").

3. **Sliding windows**: Used in KStream-KStream joins. A window is defined by a time difference -- two records join if they arrive within the specified time delta. Use for temporal correlation (e.g., "match click and impression within 5 minutes of each other").

4. **Session windows**: Dynamic-size, defined by an inactivity gap. A session closes when no new records arrive within the gap period. Use for user activity sessions (e.g., "group all actions in a user session, where sessions end after 30 minutes of inactivity").
</details>

### Q7: GlobalKTable vs KTable
**When would you choose a GlobalKTable over a KTable? What are the trade-offs?**

<details>
<summary>Answer</summary>

Choose GlobalKTable when:
- The dataset is small (fits in memory on every instance)
- You need to join with a stream that is not co-partitioned
- The data is reference/lookup data (country codes, product catalog, config)

Trade-offs:
- **Memory**: GlobalKTable is fully replicated -- every instance stores the entire dataset. KTable is partitioned.
- **Network**: GlobalKTable reads all partitions on every instance. KTable reads only assigned partitions.
- **No co-partitioning needed**: GlobalKTable joins do not require co-partitioning, which is its main advantage.
- **No aggregation**: You cannot aggregate a GlobalKTable directly.
</details>

### Q8: Topology Optimization
**What are sub-topologies and how do they affect parallel processing?**

<details>
<summary>Answer</summary>

Sub-topologies are independent parts of the processing topology separated by repartition points. Kafka Streams automatically splits the topology at points where data must be shuffled (repartitioned).

Each sub-topology can run as independent tasks, allowing parallel processing. For example, if your topology has a map operation followed by a groupBy+count, Kafka Streams may create two sub-topologies: one for the map (producing to a repartition topic) and one for the count (consuming from the repartition topic). Each can be parallelized independently.

Sub-topologies also affect task assignment and state store distribution. Understanding them helps in capacity planning.
</details>

### Q9: Interactive Queries in Distributed Setup
**How do interactive queries work when your Kafka Streams application runs on multiple instances?**

<details>
<summary>Answer</summary>

In a distributed setup, state is partitioned across instances. For interactive queries:

1. Each instance configures `application.server` with its host:port
2. When a query arrives, the instance uses `queryMetadataForKey()` to determine which instance owns the requested key
3. If the key is local, query the local state store directly
4. If the key is on another instance, proxy the request to that instance's REST endpoint

This requires implementing a REST layer on each instance and a forwarding mechanism. Kafka Streams provides the metadata but you must implement the HTTP proxying yourself.
</details>

### Q10: Error Handling Strategy
**What are the three types of exceptions in Kafka Streams and how should you handle each?**

<details>
<summary>Answer</summary>

1. **Deserialization exceptions**: Occur when a record cannot be deserialized. Handle with `DeserializationExceptionHandler` (LogAndContinue to skip, LogAndFail to stop, or custom to send to DLQ).

2. **Production exceptions**: Occur when output records cannot be produced (serialization failure, broker issues). Handle with `ProductionExceptionHandler` (CONTINUE or FAIL).

3. **Uncaught exceptions** (processor logic): Occur in your processing code. Handle with `setUncaughtExceptionHandler()` on the KafkaStreams instance. Options: REPLACE_THREAD (restart the failed thread), SHUTDOWN_CLIENT (stop this instance), SHUTDOWN_APPLICATION (stop all instances).

Best practice: Use DLQ (dead letter queue) patterns for poisoned messages, replace threads for transient failures, and shutdown for unrecoverable errors.
</details>

---

## Hands-On Questions

### H1: Build a Filtering Pipeline
**Create a Kafka Streams topology that reads from a topic `transactions`, filters out transactions with amount < 100, converts the value to uppercase, and writes to `large-transactions`. Use the DSL.**

<details>
<summary>Hint</summary>

Use `stream()` -> `filter()` -> `mapValues()` -> `to()`. Parse the amount from the value string in the filter predicate.
</details>

### H2: Session Window Aggregation
**Build a topology that reads user click events from `clicks` topic (key = userId), applies session windows with a 10-minute inactivity gap, counts clicks per session, and writes to `click-sessions`. Materialize the store as "click-session-store".**

<details>
<summary>Hint</summary>

Use `stream()` -> `groupByKey()` -> `windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(10)))` -> `count(Materialized.as("click-session-store"))` -> `toStream()` -> format the windowed key -> `to()`.
</details>

### H3: Multi-Way Join
**You have three topics: `orders` (KStream), `customers` (KTable), and `products` (GlobalKTable). Design a topology to enrich each order with customer name and product description. Explain any co-partitioning requirements.**

<details>
<summary>Hint</summary>

Join `orders` KStream with `customers` KTable first (requires co-partitioning by customerId). Then join the result with `products` GlobalKTable using a custom KeyValueMapper to extract the productId from the enriched order. The GlobalKTable join does not require co-partitioning.
</details>

### H4: Custom Aggregation with Initialization
**Create a topology that reads temperature readings (key=sensorId, value=temperature as string) and computes the running average per sensor. Output to `sensor-averages`. You will need a custom aggregate that tracks both sum and count.**

<details>
<summary>Hint</summary>

Define a custom aggregation object (or use a JSON string) that holds `{sum, count}`. Use `groupByKey()` -> `aggregate(initializer, adder, materialized)`. The adder parses the temperature, adds it to the sum, increments the count. Map the result to compute `sum/count` for the output.
</details>

### H5: Interactive Query Endpoint
**Add a REST endpoint `/api/streams/sensor-average/{sensorId}` that queries the state store from H4 and returns the current average temperature for a given sensor. Handle the case where the store is not yet ready.**

<details>
<summary>Hint</summary>

Inject `StreamsBuilderFactoryBean`, get `KafkaStreams`, call `store()` with `StoreQueryParameters`. Wrap in try-catch for `InvalidStateStoreException` (store not yet ready -- return HTTP 503). Return the average as JSON.
</details>

---

## Challenge Problems

### C1: Exactly-Once Word Count with DLQ
**Extend the word count topology to:**
1. Enable exactly-once processing guarantee
2. Handle deserialization errors by routing bad records to a `word-count-dlq` topic
3. Add a custom `UncaughtExceptionHandler` that replaces the failed thread
4. Add metrics logging every 60 seconds using the Processor API's punctuation

**Explain the performance implications of your design.**

### C2: Real-Time Leaderboard
**Design and implement a real-time gaming leaderboard system using Kafka Streams:**
- Input topic `game-scores` with key=playerId, value=`{"game":"...", "score": N}`
- Maintain a KTable of total scores per player
- Maintain a windowed count of scores in the last hour (hopping windows: 1-hour window, 5-minute advance)
- Expose REST endpoints:
  - `GET /leaderboard/total` -- top 10 players by total score
  - `GET /leaderboard/hourly` -- top 10 players by score in the last hour
  - `GET /leaderboard/player/{id}` -- a specific player's stats
- Handle late-arriving events with a 10-minute grace period

### C3: Stream-Table Duality Implementation
**Demonstrate the stream-table duality by building a system where:**
1. A KStream of user events is aggregated into a KTable (stream to table)
2. The KTable is converted back to a KStream of change events (table to stream)
3. The change events are consumed by another topology that maintains a materialized view
4. Both the "forward" and "reverse" paths produce identical final state

**Write tests using `TopologyTestDriver` to verify the duality property holds for edge cases (null values/tombstones, out-of-order events, duplicate keys).**
