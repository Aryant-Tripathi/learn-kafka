# Module 13 - Monitoring & Operations

## Table of Contents

1. [Kafka Metrics Overview](#kafka-metrics-overview)
2. [Key Broker Metrics](#key-broker-metrics)
3. [Key Producer Metrics](#key-producer-metrics)
4. [Key Consumer Metrics](#key-consumer-metrics)
5. [Monitoring Tools](#monitoring-tools)
6. [Operational Tasks](#operational-tasks)
7. [Performance Tuning](#performance-tuning)
8. [Capacity Planning](#capacity-planning)
9. [Further Reading](#further-reading)

---

## Kafka Metrics Overview

Kafka exposes metrics through **JMX (Java Management Extensions)**. Every Kafka broker, producer, and consumer is a JVM process that registers MBeans (Managed Beans) containing operational metrics. These metrics are the foundation of all Kafka monitoring.

### How JMX Works in Kafka

```
┌─────────────────────────────────────────────────────────┐
│                    Kafka Broker (JVM)                    │
│                                                         │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────┐ │
│  │  Request     │  │ Log Manager │  │  Replica Manager│ │
│  │  Handler     │  │             │  │                 │ │
│  └──────┬───────┘  └──────┬──────┘  └───────┬─────────┘ │
│         │                 │                  │           │
│         ▼                 ▼                  ▼           │
│  ┌─────────────────────────────────────────────────────┐ │
│  │              JMX MBean Server                       │ │
│  │  kafka.server:type=BrokerTopicMetrics               │ │
│  │  kafka.server:type=ReplicaManager                   │ │
│  │  kafka.network:type=RequestMetrics                  │ │
│  │  kafka.log:type=LogFlushStats                       │ │
│  └──────────────────────┬──────────────────────────────┘ │
│                         │ JMX Port (default 9999)        │
└─────────────────────────┼───────────────────────────────┘
                          │
              ┌───────────┼───────────┐
              ▼           ▼           ▼
         JConsole   JMX Exporter  Custom App
                   (Prometheus)
```

To enable JMX on a Kafka broker, set the following environment variable before starting the broker:

```bash
export KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.port=9999 \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false"
export JMX_PORT=9999
```

### JMX MBean Naming Convention

Kafka metrics follow a hierarchical naming pattern:

```
kafka.<component>:type=<type>,name=<name>[,topic=<topic>][,partition=<partition>]
```

Examples:
- `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec` -- messages received per second
- `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` -- count of under-replicated partitions
- `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce` -- produce request latency

### Metric Types

Kafka uses the **Yammer Metrics** library (now Dropwizard Metrics) which provides several metric types:

| Metric Type | Description | Example |
|-------------|-------------|---------|
| **Gauge** | Instantaneous value at a point in time | Partition count, active controller count |
| **Meter** | Rate of events over time (1m, 5m, 15m averages) | Messages in per second, bytes out per second |
| **Histogram** | Statistical distribution of values | Request latency percentiles (p50, p95, p99) |
| **Counter** | Cumulative count | Total requests, total errors |
| **Timer** | Combination of meter + histogram | Request timing |

---

## Key Broker Metrics

Broker metrics are the most critical for cluster health. Here are the metrics every Kafka operator must monitor:

### Monitoring Architecture Overview

```mermaid
graph TB
    subgraph Kafka Cluster
        B1[Broker 1<br/>JMX:9999]
        B2[Broker 2<br/>JMX:9999]
        B3[Broker 3<br/>JMX:9999]
    end

    subgraph Monitoring Stack
        JE1[JMX Exporter<br/>:7071]
        JE2[JMX Exporter<br/>:7072]
        JE3[JMX Exporter<br/>:7073]
        PROM[Prometheus<br/>Scrape + Store]
        GRAF[Grafana<br/>Dashboards]
        AM[AlertManager<br/>Alerts]
    end

    B1 --> JE1
    B2 --> JE2
    B3 --> JE3

    JE1 --> PROM
    JE2 --> PROM
    JE3 --> PROM

    PROM --> GRAF
    PROM --> AM
    AM --> |PagerDuty/Slack/Email| OPS[Operations Team]
```

### 1. Under-Replicated Partitions

**MBean:** `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions`

This is the **single most important broker metric**. It reports the number of partitions for which this broker is the leader but one or more follower replicas are not caught up. A non-zero value indicates a potential data loss risk.

**Why it matters:**
- If a broker fails when partitions are under-replicated, data loss can occur
- It can indicate broker overload, network issues, or disk problems
- Sustained under-replication suggests a systemic problem

**Healthy value:** 0

**Common causes of under-replication:**
- A broker is down or unresponsive
- Disk I/O bottleneck on a follower
- Network congestion between brokers
- Broker is overloaded (too many partitions)
- Unbalanced partition distribution

**Alert threshold:** `> 0` for more than 5 minutes.

### 2. Active Controller Count

**MBean:** `kafka.server:type=KafkaController,name=ActiveControllerCount`

Every Kafka cluster has exactly **one** active controller. This metric should be `1` on the controller broker and `0` on all others. If you sum this across all brokers, the total must be exactly `1`.

**Why it matters:**
- `0` on all brokers = **no controller** = cluster cannot elect leaders, cannot create topics
- `> 1` total = **split-brain** = catastrophic (should not happen with ZooKeeper/KRaft, but worth monitoring)

**Alert threshold:** Sum across all brokers != 1.

### 3. Request Handler Idle Ratio

**MBean:** `kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent`

This metric reports the fraction of time request handler threads are idle (not processing requests). Request handlers are the threads that actually process API requests (produce, fetch, metadata, etc.).

**Why it matters:**
- A low idle ratio means request handlers are saturated
- When handlers are saturated, request latency spikes and clients experience timeouts
- This is often the first sign of broker overload

**Healthy value:** > 0.3 (30% idle)

**Alert threshold:** `< 0.3` sustained for 5 minutes. Critical at `< 0.1`.

### 4. Network Handler Idle Ratio

**MBean:** `kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent`

Similar to request handler idle ratio, but for network threads. Network threads handle the TCP connections -- reading requests from the network and writing responses. They hand off parsed requests to the request handler pool.

**Why it matters:**
- Low idle ratio means the network layer is saturated
- Can indicate too many connections or excessively large requests

**Healthy value:** > 0.3 (30% idle)

**Alert threshold:** `< 0.3` sustained for 5 minutes.

### 5. Log Flush Latency

**MBean:** `kafka.log:type=LogFlushRateAndTimeMs,name=LogFlushRateAndTimeMs`

Measures how long it takes to flush log segments to disk. Kafka writes messages to the OS page cache first, then periodically flushes to disk (controlled by `log.flush.interval.messages` and `log.flush.interval.ms`).

**Why it matters:**
- High flush latency indicates disk I/O problems
- Can cause producer timeouts and increased end-to-end latency
- Often the first indicator of disk hardware degradation

**Alert threshold:** p99 > 500ms.

### 6. ISR Shrinks/Expands

**MBeans:**
- `kafka.server:type=ReplicaManager,name=IsrShrinksPerSec`
- `kafka.server:type=ReplicaManager,name=IsrExpandsPerSec`

These metrics track the rate at which the In-Sync Replica (ISR) set shrinks (a replica falls behind) and expands (a replica catches up).

**Why it matters:**
- Frequent ISR shrinks indicate replicas struggling to keep up
- ISR shrinks without corresponding expands indicate a broker that is down or severely degraded
- A pattern of shrink-then-expand (ISR flapping) suggests intermittent network or disk issues

**Healthy value:** Both near 0 during normal operation.

**Alert threshold:** ISR shrinks > 0 sustained for 10 minutes without matching expands.

### 7. Request/Response Latency

**MBeans:**
- `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce` -- produce request total time
- `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=FetchConsumer` -- consumer fetch total time
- `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=FetchFollower` -- follower fetch total time

Total time is broken down into:
- **RequestQueueTimeMs** -- time waiting in the request queue
- **LocalTimeMs** -- time processing on the leader
- **RemoteTimeMs** -- time waiting for followers (for acks=all)
- **ResponseQueueTimeMs** -- time waiting in the response queue
- **ResponseSendTimeMs** -- time sending the response

```mermaid
graph LR
    A[Request Arrives] --> B[Request Queue<br/>RequestQueueTimeMs]
    B --> C[Local Processing<br/>LocalTimeMs]
    C --> D[Wait for Replicas<br/>RemoteTimeMs]
    D --> E[Response Queue<br/>ResponseQueueTimeMs]
    E --> F[Send Response<br/>ResponseSendTimeMs]
    F --> G[Response Sent]

    style B fill:#ffcc00
    style C fill:#66ccff
    style D fill:#ff9966
    style E fill:#ffcc00
    style F fill:#66ccff
```

**Alert thresholds:**
- Produce p99 > 100ms (for acks=1)
- FetchConsumer p99 > 500ms

### 8. Bytes In/Out Rate

**MBeans:**
- `kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec` -- incoming data rate
- `kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec` -- outgoing data rate

These can be viewed at the broker level (total) or per-topic.

**Why it matters:**
- Helps with capacity planning and network bandwidth monitoring
- Sudden spikes may indicate runaway producers
- Bytes out is typically higher than bytes in due to consumer fan-out (multiple consumer groups)

**Alert threshold:** Based on your NIC capacity. Alert at 70% of network bandwidth.

### 9. Messages In Rate

**MBean:** `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec`

Number of messages produced per second (broker-level or per-topic).

**Why it matters:**
- Track production throughput trends
- Detect anomalies (sudden drops or spikes)
- Capacity planning

### 10. Partition Count

**MBean:** `kafka.server:type=ReplicaManager,name=PartitionCount`

Number of partitions (leaders + followers) hosted on this broker.

**Why it matters:**
- Too many partitions per broker degrades performance
- Recommended limit: **4,000 partitions per broker** (with ZooKeeper), higher with KRaft
- Uneven partition distribution causes hot spots

**Alert threshold:** > 4,000 per broker (ZooKeeper mode).

### Broker Metrics Summary Table

| Metric | MBean Suffix | Healthy Value | Alert Threshold |
|--------|-------------|---------------|-----------------|
| Under-replicated partitions | `ReplicaManager,name=UnderReplicatedPartitions` | 0 | > 0 for 5min |
| Active controller count | `KafkaController,name=ActiveControllerCount` | 1 (cluster-wide sum) | != 1 |
| Request handler idle | `KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent` | > 0.3 | < 0.3 |
| Network handler idle | `SocketServer,name=NetworkProcessorAvgIdlePercent` | > 0.3 | < 0.3 |
| Log flush latency | `LogFlushRateAndTimeMs` | p99 < 100ms | p99 > 500ms |
| ISR shrinks | `ReplicaManager,name=IsrShrinksPerSec` | ~0 | > 0 sustained |
| Produce latency | `RequestMetrics,name=TotalTimeMs,request=Produce` | p99 < 50ms | p99 > 100ms |
| Bytes in/out | `BrokerTopicMetrics,name=BytesInPerSec` | Varies | > 70% NIC capacity |
| Messages in | `BrokerTopicMetrics,name=MessagesInPerSec` | Varies | Anomaly detection |
| Partition count | `ReplicaManager,name=PartitionCount` | < 4000 | > 4000 |

---

## Key Producer Metrics

Producers expose metrics through JMX as well. These are essential for application-level monitoring.

### Producer Metric Flow

```mermaid
graph LR
    subgraph Producer Application
        APP[Application<br/>send] --> ACC[RecordAccumulator<br/>Batching]
        ACC --> SEND[Sender Thread<br/>Network I/O]
    end

    subgraph Metrics
        M1[record-send-rate]
        M2[record-error-rate]
        M3[request-latency-avg]
        M4[outgoing-byte-rate]
        M5[batch-size-avg]
        M6[compression-rate-avg]
    end

    APP -.-> M1
    APP -.-> M2
    SEND -.-> M3
    SEND -.-> M4
    ACC -.-> M5
    ACC -.-> M6
```

### 1. record-send-rate

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=record-send-rate`

Rate at which records are sent to the broker (records per second). This measures successful sends at the application level.

**What to watch:** Sudden drops indicate the producer is blocked or the broker is rejecting messages.

### 2. record-error-rate

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=record-error-rate`

Rate of records that resulted in errors. This counts errors per second, including retryable and non-retryable errors.

**What to watch:** Any sustained non-zero value needs investigation. Common errors include:
- `NotLeaderOrFollowerException` -- partition leadership changed (retryable)
- `RecordTooLargeException` -- message exceeds `max.message.bytes`
- `TimeoutException` -- delivery timeout exceeded

**Alert threshold:** `> 0` sustained for 2 minutes.

### 3. request-latency-avg

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=request-latency-avg`

Average time (ms) for a produce request to complete. This measures the time from when the producer sends the request to when it receives the acknowledgment.

**What to watch:**
- High latency with `acks=all` is expected when replicas are slow
- Sudden latency increases may indicate broker issues
- Compare with broker-side produce latency to isolate network vs. broker issues

### 4. outgoing-byte-rate

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=outgoing-byte-rate`

Rate of outgoing bytes per second to all brokers.

**What to watch:** Useful for network capacity planning. Compare with the producer's `buffer.memory` to ensure the producer can sustain its send rate.

### 5. batch-size-avg

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=batch-size-avg`

Average number of bytes per batch. A batch contains multiple records for the same partition.

**What to watch:**
- Very small batches (< 1KB) suggest `linger.ms` is too low or traffic is too sparse for effective batching
- Batches close to `batch.size` suggest the producer is sending as fast as it can
- Increasing `linger.ms` or `batch.size` may improve throughput

### 6. compression-rate-avg

**MBean:** `kafka.producer:type=producer-metrics,client-id=<client-id>,name=compression-rate-avg`

Average compression ratio (compressed size / uncompressed size). A value of 0.5 means 50% compression.

**What to watch:**
- If compression is enabled but the ratio is close to 1.0, the data is not compressible (random data, pre-compressed data)
- Typical text/JSON data achieves 0.3--0.5 with Snappy, 0.2--0.4 with LZ4, 0.15--0.35 with ZSTD

### Producer Metrics Summary

| Metric | What It Tells You | Alert Condition |
|--------|-------------------|-----------------|
| record-send-rate | Production throughput | Sudden drop > 50% |
| record-error-rate | Error frequency | > 0 sustained |
| request-latency-avg | Broker response time | > 100ms (acks=1) |
| outgoing-byte-rate | Network usage | Approaching NIC limit |
| batch-size-avg | Batching efficiency | < 1KB consistently |
| compression-rate-avg | Compression effectiveness | > 0.8 (ineffective) |

---

## Key Consumer Metrics

Consumer metrics help track consumption health and detect lag problems.

### Consumer Metric Flow

```mermaid
graph LR
    subgraph Kafka Broker
        TOPIC[Topic Partitions<br/>Latest Offset: 1000]
    end

    subgraph Consumer Application
        FETCH[Fetcher<br/>poll]
        PROC[Processing<br/>Business Logic]
        COMMIT[Offset Commit]
    end

    subgraph Key Metrics
        M1[records-consumed-rate]
        M2[records-lag / records-lag-max]
        M3[fetch-latency-avg]
        M4[commit-latency-avg]
        M5["consumer-lag<br/>(MOST IMPORTANT)"]
    end

    TOPIC --> FETCH
    FETCH --> PROC
    PROC --> COMMIT
    COMMIT --> TOPIC

    FETCH -.-> M1
    FETCH -.-> M3
    TOPIC -.-> M2
    TOPIC -.-> M5
    COMMIT -.-> M4
```

### 1. records-consumed-rate

**MBean:** `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=<client-id>,name=records-consumed-rate`

Rate of records consumed per second. This measures the consumer's throughput.

**What to watch:**
- Drops indicate the consumer is stuck, rebalancing, or the topic has no new data
- Compare with producer's `record-send-rate` to ensure consumption keeps pace

### 2. records-lag and records-lag-max

**MBeans:**
- `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=<client-id>,partition=<partition>,name=records-lag`
- `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=<client-id>,name=records-lag-max`

`records-lag` is the number of records between the consumer's current position and the latest offset on the broker, per partition. `records-lag-max` is the maximum lag across all partitions assigned to this consumer.

**What to watch:**
- Growing lag means the consumer cannot keep up with producers
- Stable non-zero lag is normal during initial catch-up
- Lag should trend toward zero under normal operation

### 3. Consumer Lag -- THE Most Important Consumer Metric

Consumer lag (also called **consumer group lag**) is the difference between the **log-end offset** (latest message in the partition) and the **committed offset** (last offset the consumer has committed). It represents how far behind the consumer is from the producer.

```
Partition Timeline:
┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
│ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │10 │11 │
└───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
                        ▲                       ▲
                   Committed                Log-End
                   Offset (5)              Offset (11)

                   ◄──── Consumer Lag = 6 ────►
```

**Why consumer lag is the #1 metric:**
- It directly measures how "real-time" your consumers are
- Growing lag = potential data processing delays, stale dashboards, delayed alerts
- It transcends individual consumer instances -- it measures the consumer group's overall health

**How to measure consumer lag:**

1. **JMX metrics** (records-lag) -- per consumer instance
2. **kafka-consumer-groups.sh** -- command-line tool
3. **Burrow** -- dedicated consumer lag monitoring tool
4. **Prometheus + JMX Exporter** -- for time-series tracking

```bash
# Check consumer group lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-consumer-group

# Output:
# GROUP           TOPIC     PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# my-group        orders    0          1000            1050            50
# my-group        orders    1          2000            2010            10
# my-group        orders    2          1500            1500            0
```

**Alert thresholds:**
- Warning: lag > 1000 records sustained for 5 minutes
- Critical: lag > 10000 records or growing continuously for 15 minutes

### 4. fetch-latency-avg

**MBean:** `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=<client-id>,name=fetch-latency-avg`

Average time (ms) for a fetch request to complete.

**What to watch:**
- High fetch latency can indicate broker overload or network issues
- Compare with `fetch.max.wait.ms` -- if latency equals this value, the broker is waiting for data (normal for low-throughput topics)

### 5. commit-latency-avg

**MBean:** `kafka.consumer:type=consumer-coordinator-metrics,client-id=<client-id>,name=commit-latency-avg`

Average time (ms) to commit offsets.

**What to watch:**
- High commit latency may indicate group coordinator issues
- Can cause rebalances if commits take too long relative to `session.timeout.ms`

### Consumer Metrics Summary

| Metric | What It Tells You | Alert Condition |
|--------|-------------------|-----------------|
| records-consumed-rate | Consumption throughput | Drop > 50% |
| records-lag-max | Worst-case lag across partitions | > 10,000 |
| consumer-lag (group) | How far behind real-time | Growing for 15min |
| fetch-latency-avg | Broker fetch response time | > 1000ms |
| commit-latency-avg | Offset commit time | > 5000ms |

---

## Monitoring Tools

### Monitoring Tool Ecosystem

```mermaid
graph TB
    subgraph "Kafka Cluster"
        B[Brokers]
        P[Producers]
        C[Consumers]
    end

    subgraph "Collection Layer"
        JMX[JMX Exporter]
        JOLOKIA[Jolokia<br/>JMX-to-HTTP]
    end

    subgraph "Storage & Processing"
        PROM[Prometheus]
        INFLUX[InfluxDB]
        ES[Elasticsearch]
    end

    subgraph "Visualization & Alerting"
        GRAFANA[Grafana]
        KIBANA[Kibana]
        PD[PagerDuty]
        SLACK[Slack]
    end

    subgraph "Kafka-Specific Tools"
        KAFKAUI[Kafka UI]
        CC[Confluent<br/>Control Center]
        BURROW[Burrow]
        CRUISE[Cruise Control]
    end

    B --> JMX
    B --> JOLOKIA
    P --> JMX
    C --> JMX

    JMX --> PROM
    JOLOKIA --> INFLUX
    JOLOKIA --> ES

    PROM --> GRAFANA
    INFLUX --> GRAFANA
    ES --> KIBANA

    GRAFANA --> PD
    GRAFANA --> SLACK

    B --> KAFKAUI
    B --> CC
    B --> BURROW
    B --> CRUISE
```

### 1. Kafka UI (What We Use in docker-compose)

**Kafka UI** (github.com/provectus/kafka-ui) is an open-source web UI for managing and monitoring Apache Kafka clusters. It is included in our docker-compose setup.

**Features:**
- Browse topics, partitions, and messages
- View consumer groups and lag
- Create/delete topics
- View broker configuration
- Schema Registry integration
- Kafka Connect monitoring

**docker-compose configuration:**

```yaml
kafka-ui:
  image: provectuslabs/kafka-ui:latest
  ports:
    - "8080:8080"
  environment:
    KAFKA_CLUSTERS_0_NAME: local
    KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
    KAFKA_CLUSTERS_0_SCHEMAREGISTRY: http://schema-registry:8081
    KAFKA_CLUSTERS_0_KAFKACONNECT_0_NAME: connect
    KAFKA_CLUSTERS_0_KAFKACONNECT_0_ADDRESS: http://kafka-connect:8083
  depends_on:
    - kafka
```

**Best for:** Development environments, small clusters, quick inspection.

### 2. Confluent Control Center

Confluent's commercial monitoring solution. Provides:
- Real-time topic inspection with message browsing
- Consumer lag monitoring with per-partition detail
- Schema evolution tracking
- Data flow monitoring (Connect, ksqlDB)
- Alerting
- Cluster health overview

**Best for:** Production environments using the Confluent Platform.

### 3. Burrow (Consumer Lag Monitoring)

**Burrow** (by LinkedIn) is a dedicated consumer lag monitoring tool. Unlike simple "current lag" checks, Burrow evaluates the **trend** of consumer lag over a sliding window.

**Burrow's lag evaluation logic:**

| Status | Meaning |
|--------|---------|
| **OK** | Consumer is consuming and lag is stable or decreasing |
| **WARNING** | Consumer lag is increasing (consumer may be falling behind) |
| **ERROR** | Consumer has stopped (offsets are not advancing but lag is growing) |
| **STOP** | Consumer offsets have not been committed recently |

Burrow is superior to simple threshold-based alerts because:
- A consumer with lag=1000 that is catching up is **OK**
- A consumer with lag=100 that is falling behind is **WARNING**
- A consumer with lag=10 that has stopped is **ERROR**

### 4. Prometheus + Grafana Setup

The most popular open-source monitoring stack for Kafka.

```mermaid
graph LR
    subgraph "Kafka Brokers"
        B1[Broker 1] --> JE1[JMX Exporter<br/>Agent :7071]
        B2[Broker 2] --> JE2[JMX Exporter<br/>Agent :7072]
        B3[Broker 3] --> JE3[JMX Exporter<br/>Agent :7073]
    end

    subgraph "Monitoring"
        PROM[Prometheus<br/>Scrape every 15s]
        GRAF[Grafana<br/>Dashboards]
        AM[AlertManager]
    end

    JE1 -->|/metrics| PROM
    JE2 -->|/metrics| PROM
    JE3 -->|/metrics| PROM

    PROM --> GRAF
    PROM --> AM
    AM --> SLACK[Slack]
    AM --> PD[PagerDuty]
    AM --> EMAIL[Email]
```

**Setup steps (covered in detail in IMPLEMENTATION.md):**

1. **JMX Exporter** -- Java agent that reads JMX metrics and exposes them as Prometheus metrics on an HTTP endpoint
2. **Prometheus** -- Scrapes the JMX Exporter endpoints at regular intervals and stores time-series data
3. **Grafana** -- Queries Prometheus and renders dashboards
4. **AlertManager** -- Receives alerts from Prometheus rules and routes them to notification channels

### 5. JMX Exporter

The **JMX Exporter** (github.com/prometheus/jmx_exporter) is the bridge between Kafka's JMX metrics and Prometheus.

It runs as a **Java agent** attached to the Kafka broker process:

```bash
export KAFKA_OPTS="-javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=7071:/opt/jmx_exporter/kafka-broker.yml"
```

The configuration file (`kafka-broker.yml`) defines which JMX metrics to expose and how to name them in Prometheus:

```yaml
lowercaseOutputName: true
rules:
  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+)><>(\w+)
    name: kafka_server_brokertopicmetrics_$1_$2
    type: GAUGE
  - pattern: kafka.server<type=ReplicaManager, name=(.+)><>Value
    name: kafka_server_replicamanager_$1
    type: GAUGE
  - pattern: kafka.network<type=RequestMetrics, name=(.+), request=(.+)><>(\w+)
    name: kafka_network_requestmetrics_$1_$3
    labels:
      request: $2
```

---

## Operational Tasks

### Operational Decision Tree

```mermaid
graph TD
    START[Operational Issue] --> Q1{What is the symptom?}

    Q1 -->|Under-replicated partitions| A1[Check broker health<br/>Check disk I/O<br/>Check network]
    Q1 -->|High latency| A2[Check request handler idle<br/>Check disk latency<br/>Check GC pauses]
    Q1 -->|Consumer lag growing| A3[Check consumer throughput<br/>Check partition count<br/>Scale consumers]
    Q1 -->|Broker disk full| A4[Reduce retention<br/>Delete old topics<br/>Add disk/broker]
    Q1 -->|Need more throughput| A5[Add partitions<br/>Add brokers<br/>Tune producer/consumer]

    A1 --> FIX1[Rolling restart?<br/>Replace broker?<br/>Reassign partitions?]
    A2 --> FIX2[Tune threads?<br/>Tune JVM?<br/>Add brokers?]
    A3 --> FIX3[Add consumers?<br/>Increase partitions?<br/>Optimize processing?]
    A4 --> FIX4[kafka-configs.sh<br/>retention.ms<br/>retention.bytes]
    A5 --> FIX5[kafka-topics.sh<br/>--alter --partitions<br/>kafka-reassign-partitions.sh]
```

### 1. Rolling Restart Procedures

A rolling restart updates or restarts brokers one at a time with zero downtime. This is the standard way to apply configuration changes, upgrade Kafka, or restart after JVM tuning.

**Prerequisites:**
- All topics must have `replication.factor >= 2`
- `min.insync.replicas` should be at least 1 less than the replication factor
- Producers should use `acks=all` for safety

**Procedure:**

```
Step 1: Pick a broker to restart
Step 2: Check for under-replicated partitions (should be 0)
Step 3: Gracefully shut down the broker
    - Kafka will transfer leadership of all partitions led by this broker
    - Controlled shutdown ensures clean handoff
Step 4: Wait for all partitions previously led by this broker to have new leaders
Step 5: Apply changes (config, upgrade, etc.)
Step 6: Start the broker
Step 7: Wait for the broker to rejoin the cluster and catch up on all replicas
Step 8: Verify no under-replicated partitions
Step 9: Repeat for the next broker
```

**Key configuration for clean shutdowns:**

```properties
# Enable controlled shutdown (default: true)
controlled.shutdown.enable=true

# Maximum retries for controlled shutdown
controlled.shutdown.max.retries=3

# Backoff time between retries
controlled.shutdown.retry.backoff.ms=5000
```

### 2. Adding/Removing Brokers

**Adding a broker:**
1. Configure the new broker with the same cluster settings (cluster.id, controller addresses, etc.)
2. Start the broker -- it joins the cluster automatically
3. The new broker has **no partitions** initially
4. Use `kafka-reassign-partitions.sh` to move partitions to the new broker

**Removing a broker:**
1. Reassign all partitions from the broker to other brokers
2. Wait for reassignment to complete
3. Shut down the broker

### 3. Partition Reassignment

`kafka-reassign-partitions.sh` is the tool for moving partitions between brokers. This is necessary when:
- Adding new brokers (they start with no partitions)
- Removing brokers (their partitions must move elsewhere)
- Rebalancing load across brokers
- Moving partitions off a broker with disk issues

**Three-step process:**

```bash
# Step 1: Generate a reassignment plan
# Create topics-to-move.json:
# {"topics": [{"topic": "orders"}, {"topic": "payments"}], "version": 1}

kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --topics-to-move-json-file topics-to-move.json \
  --broker-list "1,2,3,4" \
  --generate

# Step 2: Execute the reassignment plan (save the output from step 1)
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment-plan.json \
  --execute

# Step 3: Verify the reassignment progress
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment-plan.json \
  --verify
```

**Throttling reassignment** to avoid impacting production traffic:

```bash
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file reassignment-plan.json \
  --execute \
  --throttle 50000000  # 50 MB/s limit
```

### 4. Preferred Leader Election

Kafka assigns a **preferred leader** for each partition (the first broker in the replica list). Over time, after rolling restarts or broker failures, leaders may not be on their preferred brokers, causing unbalanced load.

```bash
# Trigger preferred leader election for all topics
kafka-leader-election.sh --bootstrap-server localhost:9092 \
  --election-type preferred --all-topic-partitions

# Or for a specific topic
kafka-leader-election.sh --bootstrap-server localhost:9092 \
  --election-type preferred \
  --topic orders --partition 0
```

**Auto leader rebalancing:**

```properties
# Broker config to enable auto leader balancing
auto.leader.rebalance.enable=true
leader.imbalance.check.interval.seconds=300
leader.imbalance.per.broker.percentage=10
```

### 5. Topic Configuration Changes

```bash
# Change retention to 7 days
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=604800000

# Change max message size to 5MB
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name large-messages \
  --alter --add-config max.message.bytes=5242880

# View current config
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --describe

# Delete a config override (revert to broker default)
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --delete-config retention.ms
```

### 6. Log Cleanup and Retention Tuning

Kafka offers two cleanup policies:

| Policy | How It Works | Use Case |
|--------|-------------|----------|
| **delete** | Removes segments older than `retention.ms` or when size exceeds `retention.bytes` | Event streams, logs |
| **compact** | Keeps only the latest value for each key | State snapshots, changelog topics |
| **delete,compact** | Both policies applied | Compact with TTL |

```bash
# Set delete policy with 3-day retention
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name events \
  --alter --add-config cleanup.policy=delete,retention.ms=259200000

# Set compact policy
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name user-profiles \
  --alter --add-config cleanup.policy=compact

# Tune compaction
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name user-profiles \
  --alter --add-config \
  min.cleanable.dirty.ratio=0.5,\
  min.compaction.lag.ms=3600000,\
  delete.retention.ms=86400000
```

---

## Performance Tuning

### Performance Tuning Decision Tree

```mermaid
graph TD
    START[Performance Issue] --> SYMPTOM{What symptom?}

    SYMPTOM -->|High produce latency| PL[Check acks setting]
    PL --> PL1{acks=all?}
    PL1 -->|Yes| PL2[Check ISR size<br/>Reduce replication factor?<br/>Tune replica.lag.time.max.ms]
    PL1 -->|No| PL3[Check batch.size and linger.ms<br/>Check broker request handler idle<br/>Check disk I/O]

    SYMPTOM -->|High consume latency| CL[Check consumer lag]
    CL --> CL1{Lag growing?}
    CL1 -->|Yes| CL2[Add consumers<br/>Increase partitions<br/>Optimize processing<br/>Increase max.poll.records]
    CL1 -->|No| CL3[Check fetch.min.bytes<br/>Check fetch.max.wait.ms<br/>Network issues?]

    SYMPTOM -->|Low throughput| LT[Check batch settings]
    LT --> LT1[Increase batch.size<br/>Increase linger.ms<br/>Enable compression<br/>Increase buffer.memory]

    SYMPTOM -->|Broker overload| BO[Check resource usage]
    BO --> BO1[CPU: tune num.network/io.threads<br/>Memory: tune JVM heap + page cache<br/>Disk: use multiple log.dirs<br/>Network: tune socket buffers]

    SYMPTOM -->|GC pauses| GC[Check JVM settings]
    GC --> GC1[Switch to G1GC<br/>Tune heap size 4-8GB<br/>Monitor GC logs]
```

### 1. OS-Level Tuning

Operating system tuning is the foundation of Kafka performance. Kafka relies heavily on the OS page cache for read performance.

#### vm.swappiness

```bash
# Set swappiness to 1 (almost never swap)
# Kafka performance degrades catastrophically when swapping
sudo sysctl vm.swappiness=1

# Make persistent in /etc/sysctl.conf
echo "vm.swappiness=1" >> /etc/sysctl.conf
```

**Why:** Kafka relies on page cache. If the OS swaps Kafka's memory to disk, performance drops by orders of magnitude. Setting swappiness to `1` (not `0`, as `0` can cause OOM kills) tells the OS to avoid swapping unless absolutely necessary.

#### File Descriptors

```bash
# Kafka opens many file handles (one per log segment per partition)
# Default 1024 is far too low for production

# Check current limit
ulimit -n

# Set to 100000+ for Kafka brokers
# In /etc/security/limits.conf:
kafka  soft  nofile  100000
kafka  hard  nofile  100000
```

**Formula:** Approximate file descriptors needed = `(partitions * segments_per_partition * 2) + connections + overhead`

#### Disk I/O Scheduler

```bash
# Use 'noop' or 'deadline' scheduler for SSDs
# Use 'deadline' for spinning disks
echo deadline > /sys/block/sda/queue/scheduler

# For NVMe drives
echo none > /sys/block/nvme0n1/queue/scheduler
```

**Why:** The default `cfq` scheduler is designed for desktop workloads with multiple processes. Kafka's sequential I/O pattern benefits from simpler schedulers.

#### Network Tuning

```bash
# Increase socket buffer sizes
sudo sysctl -w net.core.wmem_max=2097152
sudo sysctl -w net.core.rmem_max=2097152
sudo sysctl -w net.ipv4.tcp_wmem="4096 65536 2097152"
sudo sysctl -w net.ipv4.tcp_rmem="4096 65536 2097152"

# Increase maximum number of connections
sudo sysctl -w net.core.somaxconn=32768
sudo sysctl -w net.ipv4.tcp_max_syn_backlog=32768
```

### 2. JVM Tuning

Kafka brokers are JVM applications. Proper JVM tuning is critical.

#### Heap Size

```bash
# Set in kafka-server-start.sh or via KAFKA_HEAP_OPTS
export KAFKA_HEAP_OPTS="-Xms6g -Xmx6g"
```

**Guidelines:**
- **4--8 GB** for most production brokers
- **Do not** set heap too large -- Kafka relies on OS page cache, not heap
- A 32 GB machine should have 6--8 GB heap and the rest available for page cache
- Larger heap = longer GC pauses

#### Garbage Collection

```bash
# Use G1GC (recommended for Kafka)
export KAFKA_JVM_PERFORMANCE_OPTS="-XX:+UseG1GC \
  -XX:MaxGCPauseMillis=20 \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:G1HeapRegionSize=16M \
  -XX:MinMetaspaceFreeRatio=50 \
  -XX:MaxMetaspaceFreeRatio=80"
```

**Why G1GC:**
- Better handling of large heaps (4 GB+)
- Predictable pause times (target: < 20ms)
- Concurrent collection reduces stop-the-world pauses

**GC Logging (essential for troubleshooting):**

```bash
export KAFKA_JVM_PERFORMANCE_OPTS="... \
  -Xlog:gc*:file=/var/log/kafka/gc.log:time,uptime:filecount=10,filesize=100M"
```

### 3. Broker Tuning

#### Thread Configuration

```properties
# Network threads handle TCP connections (read requests, send responses)
# Default: 3. Increase for high-connection-count clusters.
num.network.threads=8

# I/O threads handle disk operations (read/write log segments)
# Default: 8. Increase if disk I/O is not the bottleneck but threads are saturated.
num.io.threads=16

# Background threads for log cleanup, compaction, etc.
background.threads=10

# Number of threads for replicated fetches
num.replica.fetchers=4
```

**Guideline:** `num.network.threads` should be at least the number of CPU cores divided by 4. `num.io.threads` should be at least the number of disks.

#### Socket Buffers

```properties
# Socket send and receive buffer sizes
# Default: 100KB. Increase for high-throughput clusters.
socket.send.buffer.bytes=1048576    # 1MB
socket.receive.buffer.bytes=1048576 # 1MB

# Maximum request size the broker will accept
message.max.bytes=10485760  # 10MB (if needed)
```

#### Log Configuration

```properties
# Number of partitions per log directory
# Use multiple directories (ideally separate disks) for parallelism
log.dirs=/data/kafka-logs-1,/data/kafka-logs-2,/data/kafka-logs-3

# Segment size (default 1GB) -- larger segments reduce file count
log.segment.bytes=1073741824

# How often to check for log cleanup
log.retention.check.interval.ms=300000
```

### 4. Producer Tuning

| Parameter | Default | Tuning Goal | Recommendation |
|-----------|---------|-------------|----------------|
| `batch.size` | 16384 (16KB) | Throughput | 32768--131072 (32KB--128KB) |
| `linger.ms` | 0 | Throughput vs latency | 5--100ms |
| `compression.type` | none | Throughput + storage | `lz4` or `snappy` for speed; `zstd` for ratio |
| `acks` | all | Durability vs latency | `all` for safety, `1` for speed |
| `buffer.memory` | 33554432 (32MB) | Sustained throughput | 64--128MB for high-throughput |
| `max.in.flight.requests.per.connection` | 5 | Throughput | Keep 5 with idempotent producer |
| `retries` | 2147483647 | Reliability | Default is fine with `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120000 (2min) | Total delivery budget | Adjust based on SLA |

**Producer tuning for maximum throughput:**

```properties
batch.size=131072
linger.ms=50
compression.type=lz4
acks=1
buffer.memory=134217728
max.in.flight.requests.per.connection=5
```

**Producer tuning for minimum latency:**

```properties
batch.size=16384
linger.ms=0
compression.type=none
acks=1
```

**Producer tuning for maximum durability:**

```properties
acks=all
enable.idempotence=true
max.in.flight.requests.per.connection=5
retries=2147483647
delivery.timeout.ms=300000
```

### 5. Consumer Tuning

| Parameter | Default | Tuning Goal | Recommendation |
|-----------|---------|-------------|----------------|
| `fetch.min.bytes` | 1 | Throughput vs latency | 1--1048576 (1B--1MB) |
| `fetch.max.bytes` | 52428800 (50MB) | Memory usage | Increase for large messages |
| `fetch.max.wait.ms` | 500 | Latency | Lower for real-time, higher for throughput |
| `max.poll.records` | 500 | Processing batch size | 100--1000 based on processing time |
| `max.partition.fetch.bytes` | 1048576 (1MB) | Memory per partition | Increase for large messages |
| `session.timeout.ms` | 45000 (45s) | Failure detection | 10000--30000 |
| `heartbeat.interval.ms` | 3000 | Heartbeat frequency | 1/3 of session.timeout.ms |
| `max.poll.interval.ms` | 300000 (5min) | Processing time budget | Based on processing time |
| `auto.offset.reset` | latest | New consumer behavior | `earliest` or `latest` |

**Consumer tuning for maximum throughput:**

```properties
fetch.min.bytes=1048576
fetch.max.wait.ms=500
max.poll.records=1000
```

**Consumer tuning for minimum latency:**

```properties
fetch.min.bytes=1
fetch.max.wait.ms=0
max.poll.records=100
```

---

## Capacity Planning

Capacity planning ensures your Kafka cluster can handle current and future load.

### Key Dimensions

```mermaid
graph TB
    CP[Capacity Planning] --> DISK[Disk Space]
    CP --> NET[Network Bandwidth]
    CP --> CPU[CPU]
    CP --> MEM[Memory]
    CP --> PART[Partitions]

    DISK --> D1["Daily data volume x retention days x replication factor"]
    NET --> N1["Peak bytes in/out + replication traffic"]
    CPU --> C1["Compression/decompression + SSL/TLS overhead"]
    MEM --> M1["JVM heap + page cache for active segments"]
    PART --> P1["Throughput / per-partition throughput"]
```

### Disk Capacity Formula

```
Total disk = (daily_data_volume_bytes * retention_days * replication_factor) / compression_ratio

Example:
- 100 GB/day incoming data
- 7 days retention
- Replication factor 3
- Compression ratio 0.5 (50% compression)

Total disk = (100 GB * 7 * 3) / 0.5 = 4,200 GB = 4.2 TB
```

**Add 20--30% headroom** for spikes and operational overhead.

### Network Capacity Formula

```
Inbound bandwidth = produce_rate_bytes_per_sec
Replication bandwidth = produce_rate * (replication_factor - 1)
Outbound bandwidth = produce_rate * num_consumer_groups
Total bandwidth = inbound + replication + outbound

Example:
- 50 MB/s produce rate
- Replication factor 3
- 3 consumer groups

Inbound: 50 MB/s
Replication: 50 * 2 = 100 MB/s
Outbound: 50 * 3 = 150 MB/s
Total per broker (3 brokers): 300 / 3 = 100 MB/s per broker
Network needed: At least 1 Gbps NIC (125 MB/s) with headroom
```

### Partition Count Selection

```
Partitions = max(T/Pp, T/Cp)

Where:
- T = target throughput (MB/s or records/s)
- Pp = per-partition producer throughput
- Cp = per-partition consumer throughput
```

**Guidelines:**
- Start with `max(num_brokers, num_consumers_in_largest_group)`
- Each partition adds overhead (~10 MB memory, file handles)
- Too many partitions increase leader election time and end-to-end latency
- Can increase partitions but **cannot decrease** them

### Capacity Planning Checklist

| Dimension | Formula | Monitoring Metric |
|-----------|---------|-------------------|
| Disk | daily_volume * retention * RF / compression | Disk usage per broker |
| Network | (produce + replication + consume) / num_brokers | BytesInPerSec + BytesOutPerSec |
| CPU | Depends on compression, SSL, consumers | CPU utilization |
| Memory | 6-8GB heap + page cache for hot data | JVM heap usage, page cache hit rate |
| Partitions | throughput / per-partition-throughput | PartitionCount, LeaderCount per broker |

---

## Further Reading

- [Kafka Monitoring and Operations - Confluent Documentation](https://docs.confluent.io/platform/current/kafka/monitoring.html)
- [Monitoring Kafka Performance - Datadog Blog](https://www.datadoghq.com/blog/monitoring-kafka-performance-metrics/)
- [Kafka Operations - Apache Kafka Documentation](https://kafka.apache.org/documentation/#operations)
- [Burrow - LinkedIn Consumer Lag Monitoring](https://github.com/linkedin/Burrow)
- [JMX Exporter for Prometheus](https://github.com/prometheus/jmx_exporter)
- [Kafka Performance Tuning - Confluent](https://docs.confluent.io/platform/current/kafka/deployment.html)
- [Kafka at Scale - LinkedIn Engineering Blog](https://engineering.linkedin.com/kafka/running-kafka-scale)
