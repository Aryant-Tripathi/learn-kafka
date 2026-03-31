# Module 07 - Kafka Streams

## Table of Contents
1. [What is Kafka Streams?](#what-is-kafka-streams)
2. [Kafka Streams vs Other Stream Processing](#kafka-streams-vs-other-stream-processing)
3. [Core Abstractions](#core-abstractions)
4. [Stream DSL Operations](#stream-dsl-operations)
5. [Processor API](#processor-api)
6. [State Stores](#state-stores)
7. [Exactly-Once Semantics](#exactly-once-semantics)
8. [Topology and Sub-Topologies](#topology-and-sub-topologies)
9. [Internal Topics](#internal-topics)
10. [Interactive Queries](#interactive-queries)
11. [Error Handling](#error-handling)
12. [Scaling Kafka Streams Applications](#scaling-kafka-streams-applications)

---

## What is Kafka Streams?

Kafka Streams is a **client library** for building real-time streaming applications and microservices. It is NOT a separate cluster or framework -- it runs inside your application as a library dependency, just like any other Java library.

### Key Characteristics

- **Just a library**: No separate cluster to deploy or manage. Your application IS the stream processor.
- **Exactly-once processing**: Built-in support for exactly-once semantics (EOS).
- **One record at a time**: Processes records one at a time (true streaming, not micro-batching).
- **Fault-tolerant**: State is backed by Kafka changelog topics, enabling automatic recovery.
- **Scalable**: Add more application instances to scale horizontally (up to the number of input partitions).
- **Built on Kafka consumer/producer**: Under the hood, Kafka Streams uses the standard Kafka consumer and producer clients.

### How It Works (High-Level)

```mermaid
graph LR
    subgraph Kafka Cluster
        IT[Input Topics]
        OT[Output Topics]
        CT[Changelog Topics]
        RT[Repartition Topics]
    end

    subgraph Your Application JVM
        KS[Kafka Streams Library]
        SS[State Stores]
    end

    IT -->|consume| KS
    KS -->|produce| OT
    KS <-->|backup/restore| CT
    KS -->|repartition| RT
    KS <--> SS
```

The Kafka Streams library reads from input topics, processes the data through a defined topology of operations, maintains local state stores for stateful operations, and writes results to output topics. Changelog topics back up state store data for fault tolerance, and repartition topics handle re-keying operations.

---

## Kafka Streams vs Other Stream Processing

| Feature | Kafka Streams | Apache Flink | Spark Streaming |
|---------|--------------|--------------|-----------------|
| **Deployment** | Library (embedded in app) | Separate cluster | Separate cluster |
| **Processing Model** | Record-at-a-time | Record-at-a-time | Micro-batch (Structured Streaming improves this) |
| **Source/Sink** | Kafka only | Multiple (Kafka, HDFS, S3, etc.) | Multiple |
| **State Management** | RocksDB + Kafka changelog | RocksDB + checkpoints | In-memory / external |
| **Exactly-Once** | Native (Kafka transactions) | Checkpoint-based | Checkpoint-based |
| **Latency** | Very low (ms) | Very low (ms) | Higher (seconds) |
| **Complexity** | Low (just a dependency) | High (cluster management) | Medium-High |
| **Scaling** | Add app instances | Add TaskManagers | Add executors |
| **Best For** | Kafka-centric pipelines | Complex event processing, multi-source | Batch + streaming hybrid |

**When to choose Kafka Streams:**
- Your input and output are both Kafka topics
- You want simplicity -- no separate cluster to manage
- You want true record-at-a-time processing with low latency
- You are building microservices that need streaming capabilities

**When to choose Flink or Spark:**
- You need to read from or write to non-Kafka sources/sinks
- You need complex event processing (CEP) patterns (Flink)
- You already have a Flink/Spark cluster
- You need batch and streaming in one framework

---

## Core Abstractions

### KStream (Event Stream)

A **KStream** represents an unbounded, continuously updating stream of records. Each record is an independent, immutable **event** (or fact). Even if two records share the same key, they are treated as separate events.

Think of it as an append-only log:
```
Key: "user-1", Value: "page_view: /home"      (event 1)
Key: "user-1", Value: "page_view: /products"   (event 2)  <-- does NOT replace event 1
Key: "user-2", Value: "page_view: /home"       (event 3)
```

**Use KStream when:** Each record is meaningful on its own -- clicks, page views, log events, transactions.

### KTable (Changelog Stream)

A **KTable** represents a changelog stream where each record is an **update** to the current state for a given key. Only the latest value per key is retained (logically).

Think of it as a continuously updated table:
```
Key: "user-1", Value: "Alice"    --> Table: {user-1: Alice}
Key: "user-2", Value: "Bob"      --> Table: {user-1: Alice, user-2: Bob}
Key: "user-1", Value: "Alicia"   --> Table: {user-1: Alicia, user-2: Bob}  <-- updated!
Key: "user-2", Value: null        --> Table: {user-1: Alicia}              <-- deleted (tombstone)
```

**Use KTable when:** You care about the current state per key -- user profiles, account balances, configuration.

### KStream vs KTable Comparison

```mermaid
graph TB
    subgraph KStream ["KStream (Event Stream)"]
        direction TB
        E1["key=A, val=1"]
        E2["key=B, val=2"]
        E3["key=A, val=3"]
        E4["key=A, val=5"]
        E1 --- E2 --- E3 --- E4
        R1["Result: All 4 records preserved<br/>A:1, B:2, A:3, A:5"]
    end

    subgraph KTable ["KTable (Changelog Stream)"]
        direction TB
        U1["key=A, val=1"]
        U2["key=B, val=2"]
        U3["key=A, val=3"]
        U4["key=A, val=5"]
        U1 --- U2 --- U3 --- U4
        R2["Result: Latest per key<br/>A:5, B:2"]
    end
```

### GlobalKTable

A **GlobalKTable** is similar to a KTable, but with one critical difference: it is **fully replicated on every application instance**. A regular KTable is partitioned -- each instance only has the data for the partitions it is assigned.

| Feature | KTable | GlobalKTable |
|---------|--------|--------------|
| **Data distribution** | Partitioned across instances | Fully replicated on every instance |
| **Memory usage** | Lower (only assigned partitions) | Higher (entire topic on each instance) |
| **Join requirement** | Data must be co-partitioned | No co-partitioning needed |
| **Use case** | Large datasets | Small reference/lookup datasets |
| **Updates** | Via consumer group rebalancing | Reads all partitions independently |

**Use GlobalKTable when:** You have small reference data (country codes, product catalog) that every instance needs for enrichment joins.

---

## Stream DSL Operations

### Stateless Operations

Stateless operations do not require any state to process each record -- they transform records independently.

#### filter / filterNot
Keeps or removes records based on a predicate.
```java
KStream<String, String> filtered = stream.filter(
    (key, value) -> value.contains("important")
);
```

#### map / mapValues
Transforms both key and value (`map`) or just the value (`mapValues`). **Important:** `map` triggers a repartition if followed by a key-based operation because the key may change. Prefer `mapValues` when you only need to change the value.
```java
// map -- changes key and value, may trigger repartition
KStream<String, Integer> mapped = stream.map(
    (key, value) -> KeyValue.pair(value.toUpperCase(), value.length())
);

// mapValues -- changes only value, no repartition
KStream<String, Integer> mappedValues = stream.mapValues(
    value -> value.length()
);
```

#### flatMap / flatMapValues
One input record produces zero or more output records.
```java
KStream<String, String> words = stream.flatMapValues(
    value -> Arrays.asList(value.split("\\s+"))
);
```

#### selectKey
Changes the key of each record. Triggers repartition if followed by a key-based operation.
```java
KStream<String, String> rekeyed = stream.selectKey(
    (key, value) -> value.substring(0, 3)
);
```

#### branch
Splits a stream into multiple streams based on predicates (Kafka 2.8+ uses `split()`).
```java
// Modern API (Kafka 2.8+)
Map<String, KStream<String, String>> branches = stream
    .split(Named.as("branch-"))
    .branch((key, value) -> value.startsWith("A"), Branched.as("a"))
    .branch((key, value) -> value.startsWith("B"), Branched.as("b"))
    .defaultBranch(Branched.as("other"));

KStream<String, String> aStream = branches.get("branch-a");
KStream<String, String> bStream = branches.get("branch-b");
```

#### merge
Combines two streams into one.
```java
KStream<String, String> merged = stream1.merge(stream2);
```

### Stateful Operations

Stateful operations maintain and query state stores to process records.

#### groupByKey / groupBy
Groups records by key (or by a new key). Required before aggregation operations.
```java
// groupByKey -- no repartition (key unchanged)
KGroupedStream<String, String> grouped = stream.groupByKey();

// groupBy -- triggers repartition (new key)
KGroupedStream<String, String> regrouped = stream.groupBy(
    (key, value) -> value.substring(0, 1)
);
```

#### count
Counts the number of records per key.
```java
KTable<String, Long> counts = grouped.count(
    Materialized.as("count-store")
);
```

#### aggregate
General-purpose aggregation with an initializer and an adder.
```java
KTable<String, Integer> aggregated = grouped.aggregate(
    () -> 0,                                        // initializer
    (key, value, aggregate) -> aggregate + value.length(),  // adder
    Materialized.<String, Integer, KeyValueStore<Bytes, byte[]>>as("agg-store")
        .withKeySerde(Serdes.String())
        .withValueSerde(Serdes.Integer())
);
```

#### reduce
Like aggregate, but the type cannot change (input and output must be the same type).
```java
KTable<String, String> reduced = grouped.reduce(
    (aggValue, newValue) -> aggValue + "," + newValue,
    Materialized.as("reduce-store")
);
```

### Joins

Joins combine data from two streams or tables. The type of join determines what data is required and the windowing behavior.

```mermaid
graph TB
    subgraph "Join Types"
        direction TB

        subgraph "KStream-KStream Join"
            SS1["Stream A"] --- SS2["Stream B"]
            SS3["Windowed join<br/>Both sides must arrive within window<br/>Always produces a KStream"]
        end

        subgraph "KStream-KTable Join"
            ST1["Stream"] --- ST2["Table"]
            ST3["Non-windowed<br/>Stream record joined with latest table value<br/>Produces a KStream"]
        end

        subgraph "KTable-KTable Join"
            TT1["Table A"] --- TT2["Table B"]
            TT3["Non-windowed<br/>Update on either side triggers join<br/>Produces a KTable"]
        end

        subgraph "KStream-GlobalKTable Join"
            SG1["Stream"] --- SG2["GlobalKTable"]
            SG3["Non-windowed, no co-partitioning needed<br/>Produces a KStream"]
        end
    end
```

| Join Type | Windowed? | Co-partitioned? | Result Type | Inner | Left | Outer |
|-----------|-----------|-----------------|-------------|-------|------|-------|
| KStream-KStream | Yes (required) | Yes | KStream | Yes | Yes | Yes |
| KStream-KTable | No | Yes | KStream | Yes | Yes | No |
| KStream-GlobalKTable | No | No | KStream | Yes | Yes | No |
| KTable-KTable | No | Yes | KTable | Yes | Yes | Yes |

**Co-partitioning requirement:** For all joins except KStream-GlobalKTable, both sides must have the same number of partitions AND be keyed on the same field. If not, you must repartition one side using `selectKey()` + `through()` or `repartition()`.

#### KStream-KStream Join Example
```java
// Both streams must have events within the 5-minute window to join
KStream<String, String> joined = leftStream.join(
    rightStream,
    (leftValue, rightValue) -> leftValue + " + " + rightValue,
    JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5)),
    StreamJoined.with(Serdes.String(), Serdes.String(), Serdes.String())
);
```

#### KStream-KTable Join Example
```java
// Stream record joins with the latest value in the table for that key
KStream<String, String> enriched = ordersStream.join(
    customersTable,
    (order, customer) -> order + " by " + customer
);
```

### Windowing

Windowing groups records into time-based buckets for aggregation.

```mermaid
graph TB
    subgraph "Windowing Types"
        direction LR

        subgraph Tumbling ["Tumbling Window"]
            T1["| 0-5min | 5-10min | 10-15min |<br/>Fixed size, no overlap, no gaps"]
        end

        subgraph Hopping ["Hopping Window"]
            H1["| 0----10min |<br/>    | 5----15min |<br/>        | 10---20min |<br/>Fixed size, overlapping, advance interval"]
        end

        subgraph Sliding ["Sliding Window"]
            S1["Window created for each pair of records<br/>within the specified time difference.<br/>Used in joins."]
        end

        subgraph Session ["Session Window"]
            SE1["| activity...gap...activity...gap |<br/>Dynamic size based on activity.<br/>Inactivity gap closes the window."]
        end
    end
```

#### Tumbling Windows
Fixed-size, non-overlapping, gap-less windows.
```java
KTable<Windowed<String>, Long> tumblingCounts = grouped
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5)))
    .count(Materialized.as("tumbling-counts"));
```

#### Hopping Windows
Fixed-size, overlapping windows that advance by a specified interval.
```java
KTable<Windowed<String>, Long> hoppingCounts = grouped
    .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(10), Duration.ofMinutes(1))
        .advanceBy(Duration.ofMinutes(5)))  // advance every 5 min, window size 10 min
    .count(Materialized.as("hopping-counts"));
```

#### Sliding Windows
Used in joins. A window is created for each pair of records within the time difference.
```java
// Used in KStream-KStream joins
JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofMinutes(5));
```

#### Session Windows
Dynamic-size windows based on activity. A period of inactivity (the gap) closes the window.
```java
KTable<Windowed<String>, Long> sessionCounts = grouped
    .windowedBy(SessionWindows.ofInactivityGapWithNoGrace(Duration.ofMinutes(5)))
    .count(Materialized.as("session-counts"));
```

---

## Processor API

The Processor API provides low-level access to the stream processing topology. It gives you full control over record processing, state store access, and scheduling.

```java
public class MyProcessor implements Processor<String, String, String, String> {
    private ProcessorContext<String, String> context;
    private KeyValueStore<String, Integer> store;

    @Override
    public void init(ProcessorContext<String, String> context) {
        this.context = context;
        this.store = context.getStateStore("my-store");
        // Schedule a punctuation every 30 seconds (wall-clock time)
        context.schedule(
            Duration.ofSeconds(30),
            PunctuationType.WALL_CLOCK_TIME,
            this::punctuate
        );
    }

    @Override
    public void process(Record<String, String> record) {
        Integer count = store.get(record.key());
        count = (count == null) ? 1 : count + 1;
        store.put(record.key(), count);
        // Forward downstream
        context.forward(new Record<>(record.key(), "count=" + count, record.timestamp()));
    }

    private void punctuate(long timestamp) {
        // Periodic processing -- e.g., emit aggregates, clean up state
        try (KeyValueIterator<String, Integer> iter = store.all()) {
            while (iter.hasNext()) {
                KeyValue<String, Integer> kv = iter.next();
                context.forward(new Record<>(kv.key, "total=" + kv.value, timestamp));
            }
        }
    }

    @Override
    public void close() {
        // Cleanup resources
    }
}
```

**When to use the Processor API:**
- You need periodic processing (punctuation)
- You need to interact with state stores directly
- You need to forward records to specific child nodes
- The DSL does not support your use case

---

## State Stores

State stores are local, fault-tolerant storage used by stateful operations (aggregations, joins, windowed operations).

```mermaid
graph TB
    subgraph "State Store Architecture"
        direction TB

        subgraph AppInstance ["Application Instance"]
            TP[Stream Task]
            TP --> RS[RocksDB State Store<br/>Local Disk]
            TP --> IM[In-Memory State Store<br/>Heap Memory]
        end

        subgraph Kafka ["Kafka Cluster"]
            CL[Changelog Topic<br/>Compact + Delete]
        end

        RS -->|"Write-ahead: every put/delete<br/>sent to changelog"| CL
        IM -->|"Same backup mechanism"| CL
        CL -->|"Restore on failover:<br/>replay changelog"| RS
        CL -->|"Restore on failover"| IM
    end
```

### State Store Types

| Type | Backed By | Persistence | Use Case |
|------|-----------|-------------|----------|
| **Persistent (RocksDB)** | RocksDB on local disk | Survives restarts (if same disk) | Large state, production default |
| **In-Memory** | JVM heap | Lost on restart (restored from changelog) | Small state, low-latency |
| **Custom** | Your implementation | Depends | Special requirements |

### Changelog Topics

Every state store has a corresponding **changelog topic** in Kafka. This topic is a compacted topic that records every state change. On failure or rebalance, the new owner of a partition restores the state store by replaying the changelog topic.

**Standby replicas:** You can configure `num.standby.replicas` to maintain warm copies of state stores on other instances, reducing restoration time during failover.

```java
// Configure standby replicas
properties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);
```

---

## Exactly-Once Semantics

Kafka Streams supports exactly-once processing (EOS) through Kafka transactions.

### How EOS Works in Kafka Streams

1. **Read** records from input topics
2. **Process** the records (including state store updates)
3. **Write** output records + consumer offset commits + state store changelog writes -- all in a single atomic transaction

If any step fails, the entire transaction is rolled back. No partial results.

### Configuration

```java
// Enable exactly-once semantics (use "exactly_once_v2" for Kafka 2.5+)
properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
```

| Guarantee | Config Value | Description |
|-----------|-------------|-------------|
| At-least-once | `at_least_once` | Default. Records may be processed more than once on failure. |
| Exactly-once (v2) | `exactly_once_v2` | Records are processed exactly once. Requires Kafka broker 2.5+. |

**Trade-off:** EOS has higher latency and lower throughput due to transactional overhead. Use it when correctness is more important than performance (financial transactions, inventory management).

---

## Topology and Sub-Topologies

A **topology** is the DAG (directed acyclic graph) of stream processing operations. It defines how data flows from source nodes, through processor nodes, to sink nodes.

```mermaid
graph LR
    subgraph "Topology Example"
        SRC1[Source: orders-topic] --> F1[Filter: amount > 100]
        F1 --> M1[Map: extract region]
        M1 --> GBK[GroupByKey]
        GBK --> AGG[Aggregate: sum amounts]
        AGG --> SINK1[Sink: regional-totals-topic]

        SRC2[Source: users-topic] --> TBL[KTable: users]
    end
```

### Sub-Topologies

Kafka Streams automatically splits the topology into **sub-topologies** at points where data needs to be repartitioned (written to and read from an internal topic). Each sub-topology can be assigned to different tasks and run in parallel.

Sub-topology boundaries occur at:
- `through()` / `repartition()` calls
- Repartition operations triggered by `selectKey()`, `map()`, or `groupBy()` followed by an aggregation

### Tasks and Threads

- **Task**: The unit of parallelism. One task processes one partition of the input topic.
- **Thread**: Each thread can run one or more tasks. Configured via `num.stream.threads`.
- **Instance**: Each application instance runs one or more threads.

Maximum parallelism = number of input topic partitions.

---

## Internal Topics

Kafka Streams automatically creates internal topics for its operation. You should NOT manually create or delete these topics.

### Changelog Topics
- **Pattern:** `<application.id>-<store-name>-changelog`
- **Purpose:** Back up state stores for fault tolerance
- **Cleanup policy:** compact (keeps latest value per key)
- **Example:** `my-app-word-counts-store-changelog`

### Repartition Topics
- **Pattern:** `<application.id>-<operation-name>-repartition`
- **Purpose:** Re-key data when a key-changing operation (map, selectKey, groupBy) is followed by a key-dependent operation (join, aggregation)
- **Cleanup policy:** delete (short retention)
- **Example:** `my-app-KSTREAM-MAP-0000000003-repartition`

---

## Interactive Queries

Interactive queries allow you to query the local state stores of a Kafka Streams application directly, without needing to materialize the results to a Kafka topic first.

### How It Works

```mermaid
graph TB
    subgraph "Interactive Queries Architecture"
        direction TB

        subgraph Instance1 ["Instance 1 (partitions 0,1)"]
            SS1[State Store<br/>Keys: A-M]
            REST1[REST API :8080]
            REST1 --> SS1
        end

        subgraph Instance2 ["Instance 2 (partitions 2,3)"]
            SS2[State Store<br/>Keys: N-Z]
            REST2[REST API :8081]
            REST2 --> SS2
        end

        CLIENT[Client] -->|"GET /count/Apple"| REST1
        REST1 -->|"Key 'Apple' is local"| SS1

        CLIENT2[Client] -->|"GET /count/Zebra"| REST1
        REST1 -->|"Key 'Zebra' not local,<br/>redirect to Instance 2"| REST2
        REST2 --> SS2
    end
```

### Querying Local State
```java
// Get a read-only handle to the state store
ReadOnlyKeyValueStore<String, Long> store = streamsBuilderFactoryBean
    .getKafkaStreams()
    .store(StoreQueryParameters.fromNameAndType(
        "word-counts-store",
        QueryableStoreTypes.keyValueStore()
    ));

// Query a specific key
Long count = store.get("hello");

// Iterate over all key-value pairs
try (KeyValueIterator<String, Long> iter = store.all()) {
    while (iter.hasNext()) {
        KeyValue<String, Long> kv = iter.next();
        System.out.println(kv.key + ": " + kv.value);
    }
}
```

### Distributed Queries (Metadata)
```java
// Find which instance has the data for a specific key
StreamsMetadata metadata = streams.queryMetadataForKey(
    "word-counts-store",
    "hello",
    Serdes.String().serializer()
);
// metadata.hostInfo() gives you the host:port of the owning instance
```

---

## Error Handling

### Deserialization Errors

When a record cannot be deserialized, you can configure how to handle it:

```java
// Option 1: Log and skip the corrupted record
properties.put(
    StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
    LogAndContinueExceptionHandler.class
);

// Option 2: Fail the application (default)
properties.put(
    StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
    LogAndFailExceptionHandler.class
);

// Option 3: Custom handler
public class MyDeserializationHandler implements DeserializationExceptionHandler {
    @Override
    public DeserializationHandlerResponse handle(ProcessorContext context,
                                                  ConsumerRecord<byte[], byte[]> record,
                                                  Exception exception) {
        // Log, send to DLQ, alert, etc.
        return DeserializationHandlerResponse.CONTINUE; // or FAIL
    }
}
```

### Production Errors

When a record cannot be produced (e.g., serialization failure on output):

```java
// Custom production exception handler
public class MyProductionHandler implements ProductionExceptionHandler {
    @Override
    public ProductionExceptionHandlerResponse handle(ProducerRecord<byte[], byte[]> record,
                                                      Exception exception) {
        // Log, alert, etc.
        return ProductionExceptionHandlerResponse.CONTINUE; // or FAIL
    }
}
```

### Uncaught Exceptions

```java
// Global uncaught exception handler (Kafka Streams 2.8+)
kafkaStreams.setUncaughtExceptionHandler(exception -> {
    // Log the exception
    log.error("Uncaught exception in Kafka Streams", exception);
    // Options: REPLACE_THREAD, SHUTDOWN_CLIENT, SHUTDOWN_APPLICATION
    return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
});
```

---

## Scaling Kafka Streams Applications

### Horizontal Scaling

```mermaid
graph TB
    subgraph "Scaling Kafka Streams"
        direction TB

        subgraph Topic ["Input Topic: 6 partitions"]
            P0[P0]
            P1[P1]
            P2[P2]
            P3[P3]
            P4[P4]
            P5[P5]
        end

        subgraph "1 Instance, 1 Thread"
            T1A["Thread 1: Tasks 0,1,2,3,4,5"]
        end

        subgraph "1 Instance, 3 Threads"
            T2A["Thread 1: Tasks 0,1"]
            T2B["Thread 2: Tasks 2,3"]
            T2C["Thread 3: Tasks 4,5"]
        end

        subgraph "3 Instances, 1 Thread Each"
            I1["Instance 1: Tasks 0,1"]
            I2["Instance 2: Tasks 2,3"]
            I3["Instance 3: Tasks 4,5"]
        end
    end
```

**Scaling strategies:**

1. **Increase threads**: Set `num.stream.threads` to use more threads within one instance.
2. **Add instances**: Deploy more instances of your application. Kafka Streams uses the consumer group protocol to rebalance tasks.
3. **Maximum parallelism**: Cannot exceed the number of input partitions. With 6 partitions, max 6 tasks = max 6 active threads/instances.

### Important Configuration for Scaling

```java
// Number of threads per instance
properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 3);

// Standby replicas for faster failover
properties.put(StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG, 1);

// State directory (ensure enough disk space)
properties.put(StreamsConfig.STATE_DIR_CONFIG, "/var/kafka-streams");

// Application server for interactive queries (host:port of this instance)
properties.put(StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:8080");
```

---

## Summary

Kafka Streams is a powerful yet simple library for building streaming applications that read from and write to Kafka. Its key advantages are its simplicity (just a library), fault tolerance (backed by Kafka), and support for exactly-once semantics. Use the DSL for common operations and the Processor API for advanced use cases. State stores, changelog topics, and interactive queries make it possible to build stateful, queryable streaming applications without external databases.
