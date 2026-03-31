# Module 13 - Monitoring & Operations: Implementation Guide

## Table of Contents

1. [Setting Up JMX Monitoring](#setting-up-jmx-monitoring)
2. [Prometheus + JMX Exporter Configuration](#prometheus--jmx-exporter-configuration)
3. [Grafana Dashboard Setup](#grafana-dashboard-setup)
4. [Key Alerts to Configure](#key-alerts-to-configure)
5. [Consumer Lag Monitoring with kafka-consumer-groups.sh](#consumer-lag-monitoring)
6. [Operational Runbooks](#operational-runbooks)

---

## Setting Up JMX Monitoring

### Enabling JMX on Kafka Brokers

JMX must be explicitly enabled on each Kafka broker. The approach varies depending on your deployment method.

### Docker Compose Setup

In our docker-compose environment, add the following environment variables to the Kafka broker service:

```yaml
# docker-compose.monitoring.yml
version: '3.8'
services:
  kafka:
    image: confluentinc/cp-kafka:7.6.0
    ports:
      - "9092:9092"
      - "9999:9999"   # JMX port
      - "7071:7071"   # JMX Exporter metrics port
    environment:
      # Standard Kafka config
      KAFKA_BROKER_ID: 1
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092

      # JMX Configuration
      KAFKA_JMX_PORT: 9999
      KAFKA_JMX_HOSTNAME: kafka
      KAFKA_JMX_OPTS: >-
        -Dcom.sun.management.jmxremote
        -Dcom.sun.management.jmxremote.authenticate=false
        -Dcom.sun.management.jmxremote.ssl=false
        -Dcom.sun.management.jmxremote.port=9999
        -Dcom.sun.management.jmxremote.rmi.port=9999
        -Djava.rmi.server.hostname=kafka

      # JMX Exporter as Java Agent
      KAFKA_OPTS: "-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent-0.20.0.jar=7071:/opt/jmx-exporter/kafka-broker.yml"
    volumes:
      - ./jmx-exporter:/opt/jmx-exporter
```

### Architecture Overview

```mermaid
graph TB
    subgraph "Docker Compose Stack"
        subgraph "Kafka Broker Container"
            BROKER[Kafka Broker Process]
            JMX[JMX MBeans<br/>Port 9999]
            JMXEXP[JMX Exporter Agent<br/>Port 7071]
            BROKER --> JMX
            BROKER --> JMXEXP
        end

        subgraph "Monitoring Containers"
            PROM[Prometheus<br/>Port 9090]
            GRAF[Grafana<br/>Port 3000]
            AM[AlertManager<br/>Port 9093]
        end

        subgraph "Kafka Tools"
            KAFKAUI[Kafka UI<br/>Port 8080]
        end
    end

    JMXEXP -->|HTTP /metrics| PROM
    PROM -->|Data Source| GRAF
    PROM -->|Alert Rules| AM
    JMX -->|JMX Protocol| KAFKAUI
```

### Verifying JMX is Working

After starting the broker with JMX enabled, verify connectivity:

```bash
# Using JConsole (GUI tool included with JDK)
jconsole localhost:9999

# Using jmxterm (command-line JMX client)
java -jar jmxterm-1.0.4-uber.jar --url localhost:9999

# Inside jmxterm:
# > domains
# > domain kafka.server
# > beans
# > get -b kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions Value
```

### Using curl to Test JMX Exporter

Once the JMX Exporter agent is running, metrics are available via HTTP:

```bash
# Fetch all Kafka metrics in Prometheus format
curl -s http://localhost:7071/metrics | head -50

# Search for specific metrics
curl -s http://localhost:7071/metrics | grep under_replicated
curl -s http://localhost:7071/metrics | grep messages_in_total
curl -s http://localhost:7071/metrics | grep request_handler
```

**Example output:**

```
# HELP kafka_server_replicamanager_underreplicatedpartitions Under-replicated partitions
# TYPE kafka_server_replicamanager_underreplicatedpartitions gauge
kafka_server_replicamanager_underreplicatedpartitions 0.0

# HELP kafka_server_brokertopicmetrics_messagesinpersec_count Total messages in
# TYPE kafka_server_brokertopicmetrics_messagesinpersec_count counter
kafka_server_brokertopicmetrics_messagesinpersec_count{topic="orders"} 15234.0
```

---

## Prometheus + JMX Exporter Configuration

### JMX Exporter Configuration File

Create the file `jmx-exporter/kafka-broker.yml`:

```yaml
# jmx-exporter/kafka-broker.yml
# JMX Exporter configuration for Kafka Brokers
# This file maps JMX MBeans to Prometheus metrics

lowercaseOutputName: true
lowercaseOutputLabelNames: true

rules:
  # ============================================
  # Broker Topic Metrics (Messages, Bytes, etc.)
  # ============================================
  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+), topic=(.+)><>Count
    name: kafka_server_brokertopicmetrics_$1_total
    type: COUNTER
    labels:
      topic: "$2"

  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+)><>Count
    name: kafka_server_brokertopicmetrics_$1_total
    type: COUNTER

  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+), topic=(.+)><>OneMinuteRate
    name: kafka_server_brokertopicmetrics_$1_rate1m
    type: GAUGE
    labels:
      topic: "$2"

  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+)><>OneMinuteRate
    name: kafka_server_brokertopicmetrics_$1_rate1m
    type: GAUGE

  # ============================================
  # Replica Manager
  # ============================================
  - pattern: kafka.server<type=ReplicaManager, name=(.+)><>Value
    name: kafka_server_replicamanager_$1
    type: GAUGE

  - pattern: kafka.server<type=ReplicaManager, name=(.+)><>Count
    name: kafka_server_replicamanager_$1_total
    type: COUNTER

  - pattern: kafka.server<type=ReplicaManager, name=(.+)><>OneMinuteRate
    name: kafka_server_replicamanager_$1_rate1m
    type: GAUGE

  # ============================================
  # Request Metrics (Latency breakdowns)
  # ============================================
  - pattern: kafka.network<type=RequestMetrics, name=RequestsPerSec, request=(.+), version=(.+)><>Count
    name: kafka_network_requestmetrics_requests_total
    type: COUNTER
    labels:
      request: "$1"
      version: "$2"

  - pattern: kafka.network<type=RequestMetrics, name=(.+)Ms, request=(.+)><>(\d+)thPercentile
    name: kafka_network_requestmetrics_$1_ms
    type: GAUGE
    labels:
      request: "$2"
      quantile: "0.$3"

  - pattern: kafka.network<type=RequestMetrics, name=(.+)Ms, request=(.+)><>Mean
    name: kafka_network_requestmetrics_$1_ms_mean
    type: GAUGE
    labels:
      request: "$2"

  # ============================================
  # Request Handler and Network Processor
  # ============================================
  - pattern: kafka.server<type=KafkaRequestHandlerPool, name=RequestHandlerAvgIdlePercent><>OneMinuteRate
    name: kafka_server_requesthandler_avg_idle_percent
    type: GAUGE

  - pattern: kafka.network<type=SocketServer, name=NetworkProcessorAvgIdlePercent><>Value
    name: kafka_network_socketserver_networkprocessor_avg_idle_percent
    type: GAUGE

  # ============================================
  # Controller Metrics
  # ============================================
  - pattern: kafka.controller<type=KafkaController, name=(.+)><>Value
    name: kafka_controller_kafkacontroller_$1
    type: GAUGE

  - pattern: kafka.controller<type=ControllerStats, name=(.+)><>Count
    name: kafka_controller_controllerstats_$1_total
    type: COUNTER

  # ============================================
  # Log Flush Stats
  # ============================================
  - pattern: kafka.log<type=LogFlushStats, name=LogFlushRateAndTimeMs><>Count
    name: kafka_log_logflushstats_logflush_total
    type: COUNTER

  - pattern: kafka.log<type=LogFlushStats, name=LogFlushRateAndTimeMs><>(\d+)thPercentile
    name: kafka_log_logflushstats_logflush_ms
    type: GAUGE
    labels:
      quantile: "0.$1"

  # ============================================
  # Partition and Log Metrics
  # ============================================
  - pattern: kafka.log<type=Log, name=Size, topic=(.+), partition=(.+)><>Value
    name: kafka_log_log_size_bytes
    type: GAUGE
    labels:
      topic: "$1"
      partition: "$2"

  - pattern: kafka.log<type=Log, name=NumLogSegments, topic=(.+), partition=(.+)><>Value
    name: kafka_log_log_numsegments
    type: GAUGE
    labels:
      topic: "$1"
      partition: "$2"

  # ============================================
  # Consumer Group Metrics (on broker)
  # ============================================
  - pattern: kafka.server<type=group-coordinator-metrics, name=(.+)><>Value
    name: kafka_server_group_coordinator_$1
    type: GAUGE

  # ============================================
  # JVM Metrics (from the broker JVM)
  # ============================================
  - pattern: java.lang<type=Memory><HeapMemoryUsage>used
    name: jvm_memory_heap_used_bytes
    type: GAUGE

  - pattern: java.lang<type=Memory><HeapMemoryUsage>max
    name: jvm_memory_heap_max_bytes
    type: GAUGE

  - pattern: java.lang<type=GarbageCollector, name=(.+)><>CollectionCount
    name: jvm_gc_collection_count_total
    type: COUNTER
    labels:
      gc: "$1"

  - pattern: java.lang<type=GarbageCollector, name=(.+)><>CollectionTime
    name: jvm_gc_collection_time_ms_total
    type: COUNTER
    labels:
      gc: "$1"

  - pattern: java.lang<type=Threading><>ThreadCount
    name: jvm_threads_current
    type: GAUGE
```

### Prometheus Configuration

Create `prometheus/prometheus.yml`:

```yaml
# prometheus/prometheus.yml
global:
  scrape_interval: 15s        # How often to scrape targets
  evaluation_interval: 15s     # How often to evaluate alerting rules
  scrape_timeout: 10s          # Timeout per scrape

# Alertmanager configuration
alerting:
  alertmanagers:
    - static_configs:
        - targets:
            - alertmanager:9093

# Load alerting rules
rule_files:
  - "alerts/kafka-alerts.yml"

# Scrape configurations
scrape_configs:
  # Prometheus self-monitoring
  - job_name: "prometheus"
    static_configs:
      - targets: ["localhost:9090"]

  # Kafka Broker metrics via JMX Exporter
  - job_name: "kafka-brokers"
    static_configs:
      - targets:
          - "kafka-1:7071"
          - "kafka-2:7072"
          - "kafka-3:7073"
        labels:
          cluster: "local"
    # Relabel to extract broker ID from target
    relabel_configs:
      - source_labels: [__address__]
        regex: "kafka-(.+):.*"
        target_label: broker_id

  # Kafka Connect metrics (if using JMX Exporter on Connect)
  - job_name: "kafka-connect"
    static_configs:
      - targets:
          - "kafka-connect:7072"
```

### Docker Compose for Full Monitoring Stack

```yaml
# docker-compose.monitoring.yml
version: '3.8'

services:
  # ============================================
  # Prometheus - Metrics Storage & Alerting
  # ============================================
  prometheus:
    image: prom/prometheus:v2.48.0
    container_name: prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
      - ./prometheus/alerts:/etc/prometheus/alerts
      - prometheus-data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.retention.time=30d'
      - '--web.enable-lifecycle'
    depends_on:
      - kafka

  # ============================================
  # Grafana - Visualization
  # ============================================
  grafana:
    image: grafana/grafana:10.2.0
    container_name: grafana
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - ./grafana/provisioning:/etc/grafana/provisioning
      - ./grafana/dashboards:/var/lib/grafana/dashboards
      - grafana-data:/var/lib/grafana
    depends_on:
      - prometheus

  # ============================================
  # AlertManager - Alert Routing
  # ============================================
  alertmanager:
    image: prom/alertmanager:v0.26.0
    container_name: alertmanager
    ports:
      - "9093:9093"
    volumes:
      - ./alertmanager/alertmanager.yml:/etc/alertmanager/alertmanager.yml

volumes:
  prometheus-data:
  grafana-data:
```

### Metric Scrape Pipeline

```mermaid
sequenceDiagram
    participant KBroker as Kafka Broker (JVM)
    participant JMXExp as JMX Exporter (Agent)
    participant Prom as Prometheus
    participant Graf as Grafana
    participant AM as AlertManager
    participant Slack as Slack/PagerDuty

    Note over KBroker: MBeans updated continuously
    loop Every 15 seconds
        Prom->>JMXExp: GET /metrics (HTTP)
        JMXExp->>KBroker: Read JMX MBeans
        KBroker-->>JMXExp: MBean values
        JMXExp-->>Prom: Prometheus format metrics
        Prom->>Prom: Store in TSDB
        Prom->>Prom: Evaluate alert rules
    end

    alt Alert condition met
        Prom->>AM: Fire alert
        AM->>Slack: Route notification
    end

    Graf->>Prom: PromQL query
    Prom-->>Graf: Time-series data
    Graf->>Graf: Render dashboard
```

---

## Grafana Dashboard Setup

### Grafana Data Source Provisioning

Create `grafana/provisioning/datasources/prometheus.yml`:

```yaml
# grafana/provisioning/datasources/prometheus.yml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: true
    jsonData:
      timeInterval: "15s"
```

### Dashboard Provisioning

Create `grafana/provisioning/dashboards/dashboards.yml`:

```yaml
# grafana/provisioning/dashboards/dashboards.yml
apiVersion: 1

providers:
  - name: "Kafka Dashboards"
    orgId: 1
    folder: "Kafka"
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /var/lib/grafana/dashboards
      foldersFromFilesStructure: true
```

### Key Dashboard Panels

Here are the essential Grafana panels to create. Each panel is defined by a PromQL query.

#### Panel 1: Under-Replicated Partitions

```
# PromQL query
kafka_server_replicamanager_underreplicatedpartitions

# Panel type: Stat
# Thresholds: 0 = green, 1+ = red
# This should be the first panel on the dashboard -- big and visible
```

#### Panel 2: Messages In Per Second (by topic)

```
# PromQL query
sum by (topic) (rate(kafka_server_brokertopicmetrics_messagesinpersec_total[5m]))

# Panel type: Time series graph
# Legend: {{topic}}
```

#### Panel 3: Bytes In/Out Per Second

```
# Bytes in
sum(rate(kafka_server_brokertopicmetrics_bytesinpersec_total[5m]))

# Bytes out
sum(rate(kafka_server_brokertopicmetrics_bytesoutpersec_total[5m]))

# Panel type: Time series graph with two series
```

#### Panel 4: Request Handler Idle Ratio

```
# PromQL query
kafka_server_requesthandler_avg_idle_percent

# Panel type: Gauge
# Thresholds: >0.3 green, 0.1-0.3 yellow, <0.1 red
```

#### Panel 5: Produce Request Latency (p99)

```
# PromQL query
kafka_network_requestmetrics_totaltimems{request="Produce", quantile="0.99"}

# Panel type: Time series
# Y-axis: milliseconds
```

#### Panel 6: Consumer Group Lag

```
# If using kafka_exporter or similar that exposes consumer lag:
kafka_consumergroup_lag

# Panel type: Time series
# Group by: consumergroup, topic, partition
```

#### Panel 7: ISR Shrinks/Expands

```
# ISR Shrinks
sum(rate(kafka_server_replicamanager_isrshrinkspersec_total[5m]))

# ISR Expands
sum(rate(kafka_server_replicamanager_isrexpandspersec_total[5m]))

# Panel type: Time series with two series
```

#### Panel 8: JVM Heap Usage

```
# PromQL query
jvm_memory_heap_used_bytes / jvm_memory_heap_max_bytes * 100

# Panel type: Gauge (percentage)
# Thresholds: <70% green, 70-85% yellow, >85% red
```

#### Panel 9: Partition Count per Broker

```
# PromQL query
kafka_server_replicamanager_partitioncount

# Panel type: Bar chart or Stat
# Group by: instance (broker)
```

#### Panel 10: Active Controller

```
# PromQL query
kafka_controller_kafkacontroller_activecontrollercount

# Panel type: Stat
# Threshold: 1 = green, 0 = red
```

### Dashboard Layout

```mermaid
graph TB
    subgraph "Kafka Overview Dashboard"
        subgraph "Row 1: Cluster Health"
            R1P1["Under-Replicated<br/>Partitions<br/>(Stat)"]
            R1P2["Active Controller<br/>(Stat)"]
            R1P3["Request Handler<br/>Idle %<br/>(Gauge)"]
            R1P4["Network Handler<br/>Idle %<br/>(Gauge)"]
        end

        subgraph "Row 2: Throughput"
            R2P1["Messages In/s<br/>by Topic<br/>(Time Series)"]
            R2P2["Bytes In/Out<br/>(Time Series)"]
        end

        subgraph "Row 3: Latency"
            R3P1["Produce Latency<br/>p50/p95/p99<br/>(Time Series)"]
            R3P2["Fetch Latency<br/>p50/p95/p99<br/>(Time Series)"]
        end

        subgraph "Row 4: Consumer Health"
            R4P1["Consumer Group Lag<br/>by Group<br/>(Time Series)"]
            R4P2["Consumer Lag<br/>Top 10<br/>(Bar Chart)"]
        end

        subgraph "Row 5: Broker Resources"
            R5P1["JVM Heap Usage<br/>(Gauge)"]
            R5P2["GC Pauses<br/>(Time Series)"]
            R5P3["Partition Count<br/>per Broker<br/>(Bar Chart)"]
        end
    end
```

---

## Key Alerts to Configure

### AlertManager Configuration

Create `alertmanager/alertmanager.yml`:

```yaml
# alertmanager/alertmanager.yml
global:
  resolve_timeout: 5m

route:
  group_by: ['alertname', 'cluster']
  group_wait: 10s
  group_interval: 10s
  repeat_interval: 1h
  receiver: 'default'
  routes:
    - match:
        severity: critical
      receiver: 'critical'
      repeat_interval: 5m
    - match:
        severity: warning
      receiver: 'warning'
      repeat_interval: 30m

receivers:
  - name: 'default'
    webhook_configs:
      - url: 'http://localhost:5001/webhook'  # Replace with your webhook

  - name: 'critical'
    # Slack example
    slack_configs:
      - api_url: 'https://hooks.slack.com/services/YOUR/SLACK/WEBHOOK'
        channel: '#kafka-critical'
        title: '{{ .GroupLabels.alertname }}'
        text: '{{ range .Alerts }}{{ .Annotations.description }}{{ end }}'
        send_resolved: true

  - name: 'warning'
    slack_configs:
      - api_url: 'https://hooks.slack.com/services/YOUR/SLACK/WEBHOOK'
        channel: '#kafka-warnings'
        title: '{{ .GroupLabels.alertname }}'
        text: '{{ range .Alerts }}{{ .Annotations.description }}{{ end }}'
        send_resolved: true
```

### Prometheus Alert Rules

Create `prometheus/alerts/kafka-alerts.yml`:

```yaml
# prometheus/alerts/kafka-alerts.yml
groups:
  # ============================================
  # Cluster Health Alerts
  # ============================================
  - name: kafka-cluster-health
    rules:
      # Under-replicated partitions
      - alert: KafkaUnderReplicatedPartitions
        expr: kafka_server_replicamanager_underreplicatedpartitions > 0
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Kafka has under-replicated partitions"
          description: >-
            Broker {{ $labels.instance }} has {{ $value }} under-replicated
            partition(s) for more than 5 minutes. This indicates potential
            data loss risk. Check broker health, disk I/O, and network.

      # No active controller
      - alert: KafkaNoActiveController
        expr: sum(kafka_controller_kafkacontroller_activecontrollercount) != 1
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Kafka cluster has no active controller"
          description: >-
            The Kafka cluster has {{ $value }} active controllers
            (expected exactly 1). The cluster cannot elect new leaders
            or process metadata changes.

      # ISR Shrinking
      - alert: KafkaISRShrinking
        expr: rate(kafka_server_replicamanager_isrshrinkspersec_total[5m]) > 0
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Kafka ISR is shrinking"
          description: >-
            Broker {{ $labels.instance }} is experiencing ISR shrinks.
            Replicas are falling out of the in-sync replica set.
            Check broker health and network connectivity.

  # ============================================
  # Broker Performance Alerts
  # ============================================
  - name: kafka-broker-performance
    rules:
      # Request handler pool exhaustion
      - alert: KafkaRequestHandlerIdleLow
        expr: kafka_server_requesthandler_avg_idle_percent < 0.3
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka request handlers are saturated"
          description: >-
            Broker {{ $labels.instance }} request handler idle ratio is
            {{ $value | printf "%.2f" }} (threshold: 0.3). Request handlers
            are becoming a bottleneck. Consider adding brokers or reducing load.

      - alert: KafkaRequestHandlerIdleCritical
        expr: kafka_server_requesthandler_avg_idle_percent < 0.1
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Kafka request handlers critically saturated"
          description: >-
            Broker {{ $labels.instance }} request handler idle ratio is
            {{ $value | printf "%.2f" }}. Clients will experience timeouts.
            Immediate action required.

      # Network handler exhaustion
      - alert: KafkaNetworkHandlerIdleLow
        expr: kafka_network_socketserver_networkprocessor_avg_idle_percent < 0.3
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka network handlers are saturated"
          description: >-
            Broker {{ $labels.instance }} network processor idle ratio is
            {{ $value | printf "%.2f" }}.

      # High produce latency
      - alert: KafkaProduceLatencyHigh
        expr: kafka_network_requestmetrics_totaltimems{request="Produce", quantile="0.99"} > 100
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka produce latency is high"
          description: >-
            Broker {{ $labels.instance }} produce request p99 latency is
            {{ $value }}ms. Check disk I/O, replication, and broker load.

      # High fetch latency
      - alert: KafkaFetchLatencyHigh
        expr: kafka_network_requestmetrics_totaltimems{request="FetchConsumer", quantile="0.99"} > 500
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka consumer fetch latency is high"
          description: >-
            Broker {{ $labels.instance }} fetch request p99 latency is
            {{ $value }}ms.

  # ============================================
  # Resource Alerts
  # ============================================
  - name: kafka-resources
    rules:
      # High JVM heap usage
      - alert: KafkaBrokerHeapUsageHigh
        expr: (jvm_memory_heap_used_bytes / jvm_memory_heap_max_bytes) > 0.85
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Kafka broker JVM heap usage is high"
          description: >-
            Broker {{ $labels.instance }} heap usage is
            {{ $value | printf "%.0f" }}%. Risk of GC pressure and OOM.

      # Too many partitions per broker
      - alert: KafkaTooManyPartitions
        expr: kafka_server_replicamanager_partitioncount > 4000
        for: 30m
        labels:
          severity: warning
        annotations:
          summary: "Kafka broker has too many partitions"
          description: >-
            Broker {{ $labels.instance }} hosts {{ $value }} partitions
            (recommended max: 4000). Consider adding brokers or consolidating topics.

  # ============================================
  # Consumer Lag Alerts
  # ============================================
  - name: kafka-consumer-lag
    rules:
      # Consumer lag growing (requires kafka_exporter or similar)
      - alert: KafkaConsumerLagHigh
        expr: kafka_consumergroup_lag > 10000
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "Kafka consumer lag is high"
          description: >-
            Consumer group {{ $labels.consumergroup }} topic
            {{ $labels.topic }} partition {{ $labels.partition }}
            has lag of {{ $value }} records.

      - alert: KafkaConsumerLagCritical
        expr: kafka_consumergroup_lag > 100000
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "Kafka consumer lag is critically high"
          description: >-
            Consumer group {{ $labels.consumergroup }} topic
            {{ $labels.topic }} partition {{ $labels.partition }}
            has lag of {{ $value }} records. Consumer may be stuck.
```

### Alerting Pipeline

```mermaid
graph LR
    PROM[Prometheus<br/>Evaluates rules<br/>every 15s] -->|Alert fires| AM[AlertManager]
    AM -->|Route by severity| ROUTE{Routing Rules}

    ROUTE -->|Critical| CRIT[Critical Channel]
    ROUTE -->|Warning| WARN[Warning Channel]
    ROUTE -->|Info| INFO[Info Channel]

    CRIT --> PD[PagerDuty<br/>Wake someone up]
    CRIT --> SLACK1["#kafka-critical<br/>Slack"]
    WARN --> SLACK2["#kafka-warnings<br/>Slack"]
    WARN --> EMAIL[Email Digest]
    INFO --> SLACK3["#kafka-info<br/>Slack"]

    AM -->|Deduplication| AM
    AM -->|Grouping| AM
    AM -->|Silencing| AM
```

---

## Consumer Lag Monitoring

### Using kafka-consumer-groups.sh

The `kafka-consumer-groups.sh` tool is the simplest way to check consumer lag.

#### List All Consumer Groups

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Output:
# order-processing-group
# analytics-group
# notification-group
```

#### Describe a Consumer Group

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-processing-group

# Output:
# GROUP                  TOPIC      PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG    CONSUMER-ID                                HOST           CLIENT-ID
# order-processing-group orders     0          15234           15250           16     consumer-1-abc123                          /172.18.0.5    consumer-1
# order-processing-group orders     1          14892           14900           8      consumer-2-def456                          /172.18.0.6    consumer-2
# order-processing-group orders     2          15100           15100           0      consumer-3-ghi789                          /172.18.0.7    consumer-3
# order-processing-group payments   0          8920            9000            80     consumer-1-abc123                          /172.18.0.5    consumer-1
# order-processing-group payments   1          8850            8855            5      consumer-2-def456                          /172.18.0.6    consumer-2
```

**Column explanations:**
- **CURRENT-OFFSET**: Last committed offset by the consumer
- **LOG-END-OFFSET**: Latest offset in the partition (latest message)
- **LAG**: LOG-END-OFFSET - CURRENT-OFFSET (how far behind)
- **CONSUMER-ID**: Unique identifier for the consumer instance
- **HOST**: IP address of the consumer

#### Check State of All Groups

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --all-groups --state

# Output:
# GROUP                  COORDINATOR (ID)   ASSIGNMENT-STRATEGY   STATE          #MEMBERS
# order-processing-group kafka:9092 (1)     range                 Stable         3
# analytics-group        kafka:9092 (1)     cooperative-sticky    Stable         2
# notification-group     kafka:9092 (1)     range                 Empty          0
```

**States:**
- **Stable** -- Group is active and consuming
- **Empty** -- Group exists but no active members (consumers may have crashed)
- **PreparingRebalance** -- Group is rebalancing
- **CompletingRebalance** -- Rebalance in progress
- **Dead** -- Group has been removed

#### Scripted Lag Monitoring

```bash
#!/bin/bash
# monitor-lag.sh -- Simple consumer lag monitoring script

BOOTSTRAP_SERVER="localhost:9092"
LAG_THRESHOLD=1000

# Get all consumer groups
GROUPS=$(kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP_SERVER --list)

for GROUP in $GROUPS; do
  # Get total lag for the group
  TOTAL_LAG=$(kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP_SERVER \
    --describe --group $GROUP 2>/dev/null \
    | awk 'NR>1 {sum += $6} END {print sum}')

  if [ "$TOTAL_LAG" -gt "$LAG_THRESHOLD" ] 2>/dev/null; then
    echo "WARNING: Consumer group '$GROUP' has total lag of $TOTAL_LAG (threshold: $LAG_THRESHOLD)"
  else
    echo "OK: Consumer group '$GROUP' lag: $TOTAL_LAG"
  fi
done
```

---

## Operational Runbooks

### Runbook 1: Rolling Restart

**When to use:** Configuration changes, Kafka version upgrades, JVM tuning changes.

```mermaid
graph TD
    START[Start Rolling Restart] --> CHECK1[Check cluster health<br/>URP = 0?]
    CHECK1 -->|No| FIX[Fix existing issues first]
    CHECK1 -->|Yes| SELECT[Select next broker to restart]
    SELECT --> DRAIN[Wait for controlled shutdown<br/>Leadership transfers]
    DRAIN --> STOP[Stop broker process]
    STOP --> CHANGE[Apply changes<br/>Config/Upgrade/etc.]
    CHANGE --> STARTB[Start broker]
    STARTB --> WAIT[Wait for broker to join cluster<br/>Wait for ISR catch-up]
    WAIT --> CHECK2[Check URP = 0?]
    CHECK2 -->|No| WAITMORE[Wait longer for catch-up]
    WAITMORE --> CHECK2
    CHECK2 -->|Yes| MORE{More brokers?}
    MORE -->|Yes| SELECT
    MORE -->|No| DONE[Rolling restart complete]
```

**Detailed steps:**

```bash
# 1. Verify cluster is healthy before starting
kafka-metadata.sh --snapshot /var/kafka-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-id <cluster-id> 2>/dev/null || \
kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions

# 2. Check there are no under-replicated partitions
# Output should be empty (no URPs)

# 3. Stop broker 1 (graceful shutdown)
# For systemd:
sudo systemctl stop kafka

# For manual:
kafka-server-stop.sh

# 4. Wait for leadership transfer (watch logs or check via admin client)
# The broker will transfer all partition leaders before shutting down

# 5. Apply changes (edit server.properties, upgrade binaries, etc.)

# 6. Start broker 1
sudo systemctl start kafka

# 7. Verify broker has rejoined and caught up
kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
# Wait until output is empty

# 8. Repeat for broker 2, broker 3, etc.
```

### Runbook 2: Partition Rebalance

**When to use:** After adding new brokers, after broker replacement, to fix uneven partition distribution.

```bash
# Step 1: Check current partition assignment
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

# Step 2: Create topics-to-move.json
cat > /tmp/topics-to-move.json << 'EOF'
{
  "topics": [
    {"topic": "orders"},
    {"topic": "payments"},
    {"topic": "inventory"}
  ],
  "version": 1
}
EOF

# Step 3: Generate reassignment plan
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --topics-to-move-json-file /tmp/topics-to-move.json \
  --broker-list "1,2,3,4" \
  --generate

# Save the "Proposed partition reassignment configuration" output to a file
# IMPORTANT: Also save the "Current partition replica assignment" for rollback!

# Step 4: Execute with throttle (to avoid impacting production)
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file /tmp/reassignment-plan.json \
  --execute \
  --throttle 50000000  # 50MB/s

# Step 5: Monitor progress
kafka-reassign-partitions.sh --bootstrap-server localhost:9092 \
  --reassignment-json-file /tmp/reassignment-plan.json \
  --verify

# Step 6: After completion, trigger preferred leader election
kafka-leader-election.sh --bootstrap-server localhost:9092 \
  --election-type preferred --all-topic-partitions
```

### Runbook 3: Recovering from Broker Failure

```mermaid
graph TD
    DETECT[Broker failure detected<br/>URP alerts firing] --> ASSESS{Is broker recoverable?}

    ASSESS -->|Yes - restart fixes it| RESTART[Restart broker<br/>Wait for ISR catch-up]
    RESTART --> VERIFY1[Verify URP = 0]

    ASSESS -->|No - hardware failure| REPLACE[Provision new broker<br/>Same broker.id<br/>Same config]
    REPLACE --> STARTB[Start new broker]
    STARTB --> CATCHUP[Broker replicates data<br/>from other replicas]
    CATCHUP --> VERIFY2[Verify URP = 0]

    ASSESS -->|No - and no replacement| REASSIGN[Reassign partitions<br/>to remaining brokers]
    REASSIGN --> LEADER[Trigger leader election]
    LEADER --> VERIFY3[Verify URP = 0]

    VERIFY1 --> DONE[Recovery complete]
    VERIFY2 --> DONE
    VERIFY3 --> DONE
```

### Runbook 4: Increasing Topic Retention

```bash
# Check current retention settings
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders --describe

# Calculate disk impact
# Current: 3 days retention, 100 GB/day = 300 GB
# New: 7 days retention, 100 GB/day = 700 GB
# Additional disk needed: 400 GB * replication_factor

# Verify sufficient disk space on all brokers
# Then apply the change:
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=604800000

# Monitor disk usage over the next few days
# The old data will not be deleted immediately -- it depends on
# log.retention.check.interval.ms (default: 5 minutes)
```

### Runbook 5: Emergency -- Consumer Group Reset

**When to use:** Consumer is stuck on bad data, need to skip messages, or reprocess from a specific point.

```bash
# IMPORTANT: All consumers in the group must be STOPPED first!

# Reset to latest (skip all existing messages)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --reset-offsets --to-latest \
  --topic orders \
  --execute

# Reset to earliest (reprocess everything)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --reset-offsets --to-earliest \
  --topic orders \
  --execute

# Reset to specific offset
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --reset-offsets --to-offset 15000 \
  --topic orders:0 \
  --execute

# Reset to specific datetime
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --reset-offsets --to-datetime "2024-01-15T10:00:00.000" \
  --topic orders \
  --execute

# Dry run first (always recommended!)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --reset-offsets --to-latest \
  --topic orders \
  --dry-run
```

### Operational Checklist

| Task | Frequency | Tool/Command |
|------|-----------|-------------|
| Check under-replicated partitions | Continuous (alert) | Prometheus/Grafana |
| Monitor consumer lag | Continuous (alert) | Burrow / kafka-consumer-groups.sh |
| Check disk usage | Daily | OS monitoring |
| Review GC logs | Weekly | GC log analysis |
| Preferred leader election | After rolling restarts | kafka-leader-election.sh |
| Verify replication factor | Weekly | kafka-topics.sh --describe |
| Check ISR shrink/expand rate | Continuous (alert) | Prometheus/Grafana |
| Review topic configurations | Monthly | kafka-configs.sh --describe |
| Capacity planning review | Monthly | Prometheus long-term metrics |
| Kafka version upgrade | Quarterly | Rolling restart procedure |
