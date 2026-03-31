# Module 07 - Kafka Streams: Implementation Guide

## Table of Contents
1. [Spring Boot Configuration](#spring-boot-configuration)
2. [StreamsBuilderFactoryBean Setup](#streamsbuilder-factorybean-setup)
3. [Word Count Example](#word-count-example)
4. [Stateful Aggregation Example](#stateful-aggregation-example)
5. [Windowed Operations Example](#windowed-operations-example)
6. [Join Example](#join-example)
7. [Interactive Queries with REST](#interactive-queries-with-rest)

---

## Spring Boot Configuration

### application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    streams:
      application-id: kafka-streams-app
      properties:
        default.key.serde: org.apache.kafka.common.serialization.Serdes$StringSerde
        default.value.serde: org.apache.kafka.common.serialization.Serdes$StringSerde
        state.dir: /tmp/kafka-streams
        num.stream.threads: 1
        processing.guarantee: at_least_once

server:
  port: 8080
```

### Architecture Overview

```mermaid
graph TB
    subgraph "Spring Boot Kafka Streams Application"
        direction TB

        APP[KafkaStreamsApplication<br/>@SpringBootApplication]

        CFG[KafkaStreamsConfig<br/>StreamsBuilderFactoryBean]

        subgraph Topologies
            WC[WordCountTopology<br/>@Component]
            AGG[AggregationTopology<br/>@Component]
            WIN[WindowedTopology<br/>@Component]
            JOIN[JoinTopology<br/>@Component]
        end

        CTRL[StreamsController<br/>Interactive Queries REST]

        APP --> CFG
        CFG --> Topologies
        CTRL -->|"query state stores"| Topologies
    end

    subgraph Kafka
        IT[Input Topics]
        OT[Output Topics]
        CT[Changelog Topics]
    end

    Topologies -->|consume| IT
    Topologies -->|produce| OT
    Topologies <-->|backup state| CT
```

---

## StreamsBuilderFactoryBean Setup

Spring Boot auto-configures a `StreamsBuilderFactoryBean` when `spring-kafka` and `kafka-streams` are on the classpath. The `KafkaStreamsConfig` class in this module provides explicit configuration for clarity.

```mermaid
graph LR
    subgraph "StreamsBuilder Lifecycle"
        SB[StreamsBuilderFactoryBean] -->|creates| B[StreamsBuilder]
        B -->|topology definitions| T[Topology]
        SB -->|starts| KS[KafkaStreams]
        KS -->|runs| T
    end
```

Key points:
- `StreamsBuilderFactoryBean` is a Spring `FactoryBean` that manages the `KafkaStreams` lifecycle
- It starts/stops with the Spring application context
- Topology beans annotated with `@Component` inject the `StreamsBuilder` to define processing logic

---

## Word Count Example

The classic word count topology reads sentences from an input topic, splits them into words, groups by word, and counts occurrences.

### Data Flow

```mermaid
graph LR
    SRC["Source Topic:<br/>word-count-input"] -->|"hello world hello"| FMV[flatMapValues<br/>split by space]
    FMV -->|"hello, world, hello"| GBK[groupBy<br/>word as key]
    GBK -->|"hello:hello, world:world, hello:hello"| CNT[count]
    CNT -->|"hello:2, world:1"| SINK["Sink Topic:<br/>word-count-output"]
    CNT -.->|"state store"| SS["word-counts-store"]
```

### Code Walkthrough (WordCountTopology.java)

1. **Read** from `word-count-input` as a KStream
2. **flatMapValues**: Split each sentence into individual words
3. **groupBy**: Re-key by the word itself (triggers repartition)
4. **count**: Count occurrences per word, materialized to a named state store
5. **toStream().to()**: Write results to `word-count-output`

---

## Stateful Aggregation Example

Aggregates order amounts by customer. Demonstrates custom aggregation with an initializer and adder.

### Data Flow

```mermaid
graph LR
    SRC["Source Topic:<br/>orders"] -->|"custId:amount"| MV[mapValues<br/>parse to Double]
    MV --> GBK[groupByKey]
    GBK --> AGG["aggregate<br/>init: 0.0<br/>add: sum amounts"]
    AGG --> SINK["Sink Topic:<br/>customer-totals"]
    AGG -.->|"state store"| SS["customer-totals-store"]
```

### Key Points
- Uses `Materialized.as("customer-totals-store")` to name the state store for interactive queries
- Custom Serdes specified for the value type (Double)
- The aggregation maintains a running total per customer

---

## Windowed Operations Example

Counts events per key within tumbling 1-minute windows. Useful for real-time dashboards showing activity rates.

### Data Flow

```mermaid
graph LR
    SRC["Source Topic:<br/>events"] --> GBK[groupByKey]
    GBK --> WIN["windowedBy<br/>Tumbling 1-min"]
    WIN --> CNT[count]
    CNT --> MAP["map: format<br/>windowed key"]
    MAP --> SINK["Sink Topic:<br/>windowed-counts"]
    CNT -.->|"windowed state store"| SS["event-window-counts-store"]
```

### Window Visualization

```mermaid
gantt
    title Tumbling Window Example (1-minute windows)
    dateFormat mm:ss
    axisFormat %M:%S
    section Events
    event-A : 00:10, 1s
    event-B : 00:25, 1s
    event-A : 00:45, 1s
    event-A : 01:15, 1s
    event-B : 01:50, 1s
    section Windows
    Window 00:00-01:00 : 00:00, 60s
    Window 01:00-02:00 : 01:00, 60s
```

Result for Window 00:00-01:00: A=2, B=1. Result for Window 01:00-02:00: A=1, B=1.

---

## Join Example

Joins an orders stream (KStream) with a customers table (KTable) to enrich orders with customer names.

### Data Flow

```mermaid
graph LR
    subgraph "KStream: orders"
        O1["key=cust-1, val=order-100"]
        O2["key=cust-2, val=order-200"]
    end

    subgraph "KTable: customers"
        C1["key=cust-1, val=Alice"]
        C2["key=cust-2, val=Bob"]
    end

    JOIN["leftJoin<br/>by matching key"]

    O1 --> JOIN
    O2 --> JOIN
    C1 --> JOIN
    C2 --> JOIN

    JOIN --> R1["key=cust-1, val=order-100 by Alice"]
    JOIN --> R2["key=cust-2, val=order-200 by Bob"]

    R1 --> SINK["Sink: enriched-orders"]
    R2 --> SINK
```

### Key Points

- **Co-partitioning required**: Both `orders` and `customers` topics must have the same number of partitions and use the same partitioning strategy on the key
- **Left join** ensures that orders without a matching customer still pass through (with null customer name)
- The KTable is continuously updated as new customer records arrive

---

## Interactive Queries with REST

The `StreamsController` exposes REST endpoints to query state stores directly, avoiding the need to consume from output topics.

### Architecture

```mermaid
graph TB
    subgraph "REST API"
        EP1["GET /api/streams/wordcount/{word}"]
        EP2["GET /api/streams/wordcount"]
        EP3["GET /api/streams/customer-total/{customerId}"]
    end

    subgraph "Kafka Streams"
        SS1["word-counts-store"]
        SS2["customer-totals-store"]
    end

    EP1 -->|"store.get(word)"| SS1
    EP2 -->|"store.all()"| SS1
    EP3 -->|"store.get(customerId)"| SS2
```

### How Interactive Queries Work

1. Spring's `StreamsBuilderFactoryBean` gives access to the underlying `KafkaStreams` instance
2. Use `KafkaStreams.store()` to get a read-only handle to a state store
3. Query the store using `get(key)`, `range(from, to)`, or `all()`
4. Return results via REST endpoints

### Multi-Instance Considerations

For distributed deployments where state is partitioned across instances:
- Configure `application.server` in each instance to its host:port
- Use `KafkaStreams.queryMetadataForKey()` to find which instance owns a key
- Proxy the request to the correct instance if the key is not local

---

## Running the Examples

### Prerequisites
1. Kafka broker running on `localhost:9092`
2. Create the required topics:
```bash
kafka-topics.sh --create --topic word-count-input --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic word-count-output --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic orders --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic customers --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic enriched-orders --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic windowed-counts --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic customer-totals --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

### Testing

1. Start the application: `mvn spring-boot:run`
2. Produce test data:
```bash
# Word count
echo "hello world hello kafka streams" | kafka-console-producer.sh --topic word-count-input --bootstrap-server localhost:9092

# Orders (key:value format)
kafka-console-producer.sh --topic orders --bootstrap-server localhost:9092 --property "parse.key=true" --property "key.separator=:"
> cust-1:order-100-amount-50.0
> cust-2:order-200-amount-75.0
```

3. Query interactive endpoints:
```bash
curl http://localhost:8080/api/streams/wordcount/hello
curl http://localhost:8080/api/streams/wordcount
curl http://localhost:8080/api/streams/customer-total/cust-1
```
