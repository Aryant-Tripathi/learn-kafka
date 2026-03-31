# Module 11 - KRaft Mode: Implementation Guide

## Table of Contents

1. [Setting Up Kafka in KRaft Mode](#setting-up-kafka-in-kraft-mode)
2. [Docker Setup for KRaft](#docker-setup-for-kraft)
3. [Configuration Files Explained](#configuration-files-explained)
4. [Multi-Node KRaft Cluster Setup](#multi-node-kraft-cluster-setup)
5. [Monitoring KRaft Controllers](#monitoring-kraft-controllers)
6. [Migration Guide from ZooKeeper](#migration-guide-from-zookeeper)

---

## Setting Up Kafka in KRaft Mode

### Single-Node KRaft (Local Development)

This sets up a single Kafka node running in combined mode (both broker and controller) without ZooKeeper.

```mermaid
graph TB
    subgraph "Single Node KRaft"
        N[Kafka Node<br/>process.roles=broker,controller<br/>node.id=1<br/>:9092 broker<br/>:9093 controller]
    end

    P[Producer] -->|:9092| N
    C[Consumer] -->|:9092| N

    style N fill:#9C27B0,color:#fff
```

#### Step 1: Download Kafka

```bash
# Download Kafka (3.7+ recommended for KRaft)
wget https://downloads.apache.org/kafka/3.7.0/kafka_2.13-3.7.0.tgz
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0
```

#### Step 2: Create KRaft Configuration

```bash
# Create a KRaft config based on the provided template
cp config/kraft/server.properties config/kraft/my-server.properties
```

Edit `config/kraft/my-server.properties`:

```properties
# Node identity
node.id=1
process.roles=broker,controller

# Listeners
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT

# Controller quorum (just this node)
controller.quorum.voters=1@localhost:9093

# Log directory
log.dirs=/tmp/kraft-combined-logs

# Topic defaults
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
```

#### Step 3: Generate a Cluster ID and Format Storage

```bash
# Generate a unique cluster ID
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
echo "Cluster ID: $KAFKA_CLUSTER_ID"

# Format the log directory with the cluster ID
bin/kafka-storage.sh format \
  -t $KAFKA_CLUSTER_ID \
  -c config/kraft/my-server.properties
```

Expected output:
```
Formatting /tmp/kraft-combined-logs with metadata.version 3.7-IV4.
```

#### Step 4: Start Kafka in KRaft Mode

```bash
# Start the broker (no ZooKeeper needed!)
bin/kafka-server-start.sh config/kraft/my-server.properties
```

#### Step 5: Verify It Works

```bash
# In another terminal:

# Create a topic
bin/kafka-topics.sh --create \
  --topic kraft-test \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# List topics
bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Produce messages
echo "Hello KRaft!" | bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic kraft-test

# Consume messages
bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic kraft-test \
  --from-beginning
```

---

## Docker Setup for KRaft

### Single-Node Docker KRaft

```yaml
# docker-compose-kraft-single.yml
version: '3.8'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka
    container_name: kafka-kraft
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
    volumes:
      - kafka-data:/var/lib/kafka/data

volumes:
  kafka-data:
```

```bash
# Start
docker compose -f docker-compose-kraft-single.yml up -d

# Verify
docker exec kafka-kraft kafka-topics --list --bootstrap-server localhost:9092

# Create a test topic
docker exec kafka-kraft kafka-topics --create \
  --topic kraft-test \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Three-Node Docker KRaft (Combined Mode)

```yaml
# docker-compose-kraft-combined.yml
version: '3.8'
services:
  kafka-1:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka-1
    container_name: kafka-kraft-1
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-1:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  kafka-2:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka-2
    container_name: kafka-kraft-2
    ports:
      - "9093:9092"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-2:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  kafka-3:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka-3
    container_name: kafka-kraft-3
    ports:
      - "9094:9092"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-3:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
```

```bash
# Start the 3-node cluster
docker compose -f docker-compose-kraft-combined.yml up -d

# Wait for all brokers to be ready
sleep 15

# Verify all brokers are registered
docker exec kafka-kraft-1 kafka-metadata --snapshot \
  /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log \
  --cluster-id MkU3OEVBNTcwNTJENDM2Qk 2>/dev/null || \
  echo "Use kafka-broker-api-versions to check brokers"

# Check broker count via metadata
docker exec kafka-kraft-1 kafka-broker-api-versions \
  --bootstrap-server kafka-1:9092 2>&1 | head -5

# Create a replicated topic
docker exec kafka-kraft-1 kafka-topics --create \
  --topic replicated-kraft-topic \
  --bootstrap-server kafka-1:9092 \
  --partitions 6 \
  --replication-factor 3

# Describe the topic
docker exec kafka-kraft-1 kafka-topics --describe \
  --topic replicated-kraft-topic \
  --bootstrap-server kafka-1:9092
```

---

## Configuration Files Explained

### Configuration Hierarchy

```mermaid
graph TB
    subgraph "KRaft Configuration"
        COMMON[Common Config<br/>node.id, cluster.id<br/>controller.quorum.voters]

        CTRL[Controller Config<br/>process.roles=controller<br/>controller listeners<br/>metadata log settings]

        BRK[Broker Config<br/>process.roles=broker<br/>client listeners<br/>data log settings]

        COMB[Combined Config<br/>process.roles=broker,controller<br/>all listeners<br/>all settings]
    end

    COMMON --> CTRL
    COMMON --> BRK
    COMMON --> COMB

    style COMMON fill:#FF9800,color:#fff
    style CTRL fill:#4CAF50,color:#fff
    style BRK fill:#2196F3,color:#fff
    style COMB fill:#9C27B0,color:#fff
```

### Complete Isolated Mode Configuration

**Controller node (`controller.properties`):**

```properties
########################
# KRaft Controller Config
########################

# Identity
node.id=1
process.roles=controller
cluster.id=MkU3OEVBNTcwNTJENDM2Qk

# Controller quorum
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Listeners (controller only)
listeners=CONTROLLER://0.0.0.0:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT

# Metadata log storage
log.dirs=/var/kafka/controller-logs

# Metadata snapshot settings
# Take a snapshot every 20MB of new metadata records
metadata.log.max.record.bytes.between.snapshots=20971520

# Controller timing
controller.quorum.election.timeout.ms=1000
controller.quorum.fetch.timeout.ms=2000
controller.quorum.election.backoff.max.ms=1000

# Metrics
metric.reporters=org.apache.kafka.common.metrics.JmxReporter
```

**Broker node (`broker.properties`):**

```properties
########################
# KRaft Broker Config
########################

# Identity
node.id=4
process.roles=broker
cluster.id=MkU3OEVBNTcwNTJENDM2Qk

# Controller connection
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT

# Broker listeners (for clients)
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://broker1:9092
inter.broker.listener.name=PLAINTEXT

# Data storage
log.dirs=/var/kafka/data
num.partitions=3

# Replication
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

# Broker heartbeat to controller
broker.heartbeat.interval.ms=2000
broker.session.timeout.ms=9000

# Log retention
log.retention.hours=168
log.segment.bytes=1073741824
log.retention.check.interval.ms=300000
```

### Storage Initialization

Every KRaft node must have its storage formatted before first start:

```bash
# Generate cluster ID (do this ONCE for the entire cluster)
CLUSTER_ID=$(kafka-storage.sh random-uuid)

# Format each controller node
kafka-storage.sh format -t $CLUSTER_ID -c controller.properties

# Format each broker node
kafka-storage.sh format -t $CLUSTER_ID -c broker.properties
```

The `format` command creates the initial directory structure and `meta.properties` file:

```properties
# meta.properties (auto-generated)
cluster.id=MkU3OEVBNTcwNTJENDM2Qk
node.id=1
version=1
```

---

## Multi-Node KRaft Cluster Setup

### Isolated Mode: 3 Controllers + 3 Brokers

```mermaid
graph TB
    subgraph "KRaft Cluster - Isolated Mode"
        subgraph "Controller Quorum (Lightweight VMs)"
            C1[Controller 1<br/>node.id=1<br/>:9093]
            C2[Controller 2<br/>node.id=2<br/>:9093]
            C3[Controller 3<br/>node.id=3<br/>:9093]

            C1 <-->|Raft| C2
            C2 <-->|Raft| C3
            C3 <-->|Raft| C1
        end

        subgraph "Broker Nodes (Data-Heavy VMs)"
            B1[Broker 1<br/>node.id=4<br/>:9092]
            B2[Broker 2<br/>node.id=5<br/>:9092]
            B3[Broker 3<br/>node.id=6<br/>:9092]
        end

        C1 -.->|metadata| B1
        C1 -.->|metadata| B2
        C1 -.->|metadata| B3
    end

    style C1 fill:#4CAF50,color:#fff
    style C2 fill:#8BC34A,color:#fff
    style C3 fill:#8BC34A,color:#fff
    style B1 fill:#2196F3,color:#fff
    style B2 fill:#2196F3,color:#fff
    style B3 fill:#2196F3,color:#fff
```

### Docker Compose for Isolated Mode

```yaml
# docker-compose-kraft-isolated.yml
version: '3.8'
services:
  # ====== Controllers ======
  controller-1:
    image: confluentinc/cp-kafka:7.5.0
    hostname: controller-1
    container_name: controller-1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: controller
      KAFKA_LISTENERS: CONTROLLER://0.0.0.0:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  controller-2:
    image: confluentinc/cp-kafka:7.5.0
    hostname: controller-2
    container_name: controller-2
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: controller
      KAFKA_LISTENERS: CONTROLLER://0.0.0.0:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  controller-3:
    image: confluentinc/cp-kafka:7.5.0
    hostname: controller-3
    container_name: controller-3
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: controller
      KAFKA_LISTENERS: CONTROLLER://0.0.0.0:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  # ====== Brokers ======
  broker-1:
    image: confluentinc/cp-kafka:7.5.0
    hostname: broker-1
    container_name: broker-1
    depends_on:
      - controller-1
      - controller-2
      - controller-3
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 4
      KAFKA_PROCESS_ROLES: broker
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://broker-1:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  broker-2:
    image: confluentinc/cp-kafka:7.5.0
    hostname: broker-2
    container_name: broker-2
    depends_on:
      - controller-1
      - controller-2
      - controller-3
    ports:
      - "9093:9092"
    environment:
      KAFKA_NODE_ID: 5
      KAFKA_PROCESS_ROLES: broker
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://broker-2:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk

  broker-3:
    image: confluentinc/cp-kafka:7.5.0
    hostname: broker-3
    container_name: broker-3
    depends_on:
      - controller-1
      - controller-2
      - controller-3
    ports:
      - "9094:9092"
    environment:
      KAFKA_NODE_ID: 6
      KAFKA_PROCESS_ROLES: broker
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://broker-3:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@controller-1:9093,2@controller-2:9093,3@controller-3:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_MIN_INSYNC_REPLICAS: 2
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
```

### Starting and Validating the Cluster

```bash
# Start the full cluster
docker compose -f docker-compose-kraft-isolated.yml up -d

# Wait for brokers to register
sleep 20

# Verify all brokers are visible
docker exec broker-1 kafka-broker-api-versions \
  --bootstrap-server broker-1:9092 2>&1 | grep "^broker-"

# Create a topic with replication
docker exec broker-1 kafka-topics --create \
  --topic high-availability-test \
  --bootstrap-server broker-1:9092 \
  --partitions 6 \
  --replication-factor 3

# Describe the topic to see leader distribution
docker exec broker-1 kafka-topics --describe \
  --topic high-availability-test \
  --bootstrap-server broker-1:9092

# Test fault tolerance: kill a broker
docker stop broker-2

# Verify the topic is still available
docker exec broker-1 kafka-topics --describe \
  --topic high-availability-test \
  --bootstrap-server broker-1:9092
# Leaders should have moved away from node 5 (broker-2)

# Restart broker-2
docker start broker-2

# Test controller fault tolerance: kill a controller
docker stop controller-1

# Cluster should still function
docker exec broker-1 kafka-topics --create \
  --topic controller-failover-test \
  --bootstrap-server broker-1:9092 \
  --partitions 3 \
  --replication-factor 3

docker start controller-1
```

---

## Monitoring KRaft Controllers

### Key KRaft Metrics

```mermaid
graph TB
    subgraph "KRaft Monitoring"
        subgraph "Controller Metrics"
            CM1[ActiveControllerCount<br/>Should be exactly 1 across cluster]
            CM2[MetadataCommitLatency<br/>Time to commit metadata]
            CM3[MetadataCommitRate<br/>Metadata commits per second]
            CM4[LastAppliedRecordOffset<br/>Latest metadata offset]
            CM5[LastAppliedRecordTimestamp<br/>Latest metadata time]
        end

        subgraph "Raft Metrics"
            RM1[CurrentLeader<br/>Active controller node ID]
            RM2[CurrentEpoch<br/>Raft term number]
            RM3[ReplicationLatency<br/>Raft replication time]
            RM4[CommitLatency<br/>Time for quorum agreement]
            RM5[FetchRecordsRate<br/>Records fetched by followers]
        end

        subgraph "Broker-Controller Metrics"
            BM1[LastAppliedRecordLag<br/>Broker metadata lag]
            BM2[MetadataLoadRetries<br/>Failed metadata loads]
            BM3[BrokerRegistrationTime<br/>Time to register with controller]
        end
    end
```

### Monitoring via JMX

```bash
# Key JMX MBeans for KRaft

# Active controller count (should be 1 cluster-wide)
# MBean: kafka.controller:type=KafkaController,name=ActiveControllerCount

# Current Raft leader
# MBean: kafka.server:type=raft-metrics,name=current-leader

# Raft current epoch (term)
# MBean: kafka.server:type=raft-metrics,name=current-epoch

# Metadata commit latency
# MBean: kafka.server:type=raft-metrics,name=commit-latency-avg

# Last applied record offset
# MBean: kafka.server:type=raft-metrics,name=last-applied-record-offset

# Metadata log size
# MBean: kafka.server:type=raft-metrics,name=log-end-offset
```

### Health Check Script for KRaft

```bash
#!/bin/bash
# kraft-health-check.sh

BOOTSTRAP="${1:-localhost:9092}"
CLUSTER_NAME="${2:-kraft-cluster}"

echo "=== KRaft Cluster Health Check: $CLUSTER_NAME ==="
echo ""

# Check if the cluster is reachable
echo "1. Cluster Connectivity"
if docker exec broker-1 kafka-broker-api-versions \
  --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1; then
  echo "   PASS: Cluster is reachable"
else
  echo "   FAIL: Cannot reach cluster at $BOOTSTRAP"
  exit 1
fi

# List brokers
echo ""
echo "2. Registered Brokers"
BROKERS=$(docker exec broker-1 kafka-broker-api-versions \
  --bootstrap-server "$BOOTSTRAP" 2>&1 | grep "^[a-z]" | wc -l)
echo "   Active brokers: $BROKERS"

# Check metadata quorum status
echo ""
echo "3. Controller Quorum Status"
docker exec broker-1 kafka-metadata --bootstrap-server "$BOOTSTRAP" \
  --describe --status 2>/dev/null || \
  echo "   (kafka-metadata command may not be available in this version)"

# Check for under-replicated partitions
echo ""
echo "4. Under-Replicated Partitions"
URP=$(docker exec broker-1 kafka-topics --describe \
  --bootstrap-server "$BOOTSTRAP" \
  --under-replicated-partitions 2>&1)
if [ -z "$URP" ]; then
  echo "   PASS: No under-replicated partitions"
else
  echo "   WARN: Under-replicated partitions found:"
  echo "   $URP"
fi

# Check for offline partitions
echo ""
echo "5. Offline Partitions"
OFFLINE=$(docker exec broker-1 kafka-topics --describe \
  --bootstrap-server "$BOOTSTRAP" \
  --unavailable-partitions 2>&1)
if [ -z "$OFFLINE" ]; then
  echo "   PASS: No offline partitions"
else
  echo "   CRITICAL: Offline partitions:"
  echo "   $OFFLINE"
fi

# Test produce/consume
echo ""
echo "6. Produce/Consume Test"
TEST_TOPIC="__health-check-$(date +%s)"
docker exec broker-1 kafka-topics --create \
  --topic "$TEST_TOPIC" \
  --bootstrap-server "$BOOTSTRAP" \
  --partitions 1 \
  --replication-factor 1 > /dev/null 2>&1

docker exec broker-1 bash -c "echo 'health-check' | kafka-console-producer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TEST_TOPIC" 2>/dev/null

RESULT=$(docker exec broker-1 kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP" \
  --topic "$TEST_TOPIC" \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 10000 2>/dev/null)

if [ "$RESULT" = "health-check" ]; then
  echo "   PASS: Produce/consume working"
else
  echo "   FAIL: Produce/consume test failed"
fi

# Cleanup
docker exec broker-1 kafka-topics --delete \
  --topic "$TEST_TOPIC" \
  --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1

echo ""
echo "=== Health Check Complete ==="
```

### Monitoring with Docker Logs

```bash
# View controller logs (look for leader election events)
docker logs controller-1 2>&1 | grep -i "leader\|election\|quorum"

# View broker registration events
docker logs broker-1 2>&1 | grep -i "registered\|fenced\|unfenced"

# Watch for metadata updates in real time
docker logs -f controller-1 2>&1 | grep -i "metadata\|commit\|snapshot"
```

---

## Migration Guide from ZooKeeper

### Migration Overview

```mermaid
graph LR
    subgraph "Phase 1"
        P1[Deploy KRaft<br/>Controllers]
    end

    subgraph "Phase 2"
        P2[Enable Bridge<br/>Mode]
    end

    subgraph "Phase 3"
        P3[Migrate Brokers<br/>Rolling Restart]
    end

    subgraph "Phase 4"
        P4[Verify Migration<br/>Complete]
    end

    subgraph "Phase 5"
        P5[Remove ZooKeeper<br/>Dependency]
    end

    subgraph "Phase 6"
        P6[Decommission<br/>ZooKeeper]
    end

    P1 --> P2 --> P3 --> P4 --> P5 --> P6

    style P1 fill:#2196F3,color:#fff
    style P2 fill:#FF9800,color:#fff
    style P3 fill:#FF9800,color:#fff
    style P4 fill:#4CAF50,color:#fff
    style P5 fill:#4CAF50,color:#fff
    style P6 fill:#f44336,color:#fff
```

### Detailed Migration Steps

#### Pre-Migration Checklist

```bash
# 1. Verify current cluster health
kafka-topics.sh --describe --bootstrap-server localhost:9092 --under-replicated-partitions
# Should be empty

# 2. Check Kafka version (must be 3.4+ for migration)
kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -1

# 3. Record the cluster ID from ZooKeeper
zookeeper-shell.sh localhost:2181 get /cluster/id
# Note the "id" value, e.g., "abc123..."

# 4. Backup ZooKeeper data
# (standard ZooKeeper backup procedure)
```

#### Phase 1: Deploy KRaft Controllers

```bash
# Create controller configuration
cat > controller-migration.properties << 'EOF'
node.id=100
process.roles=controller
listeners=CONTROLLER://0.0.0.0:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT
controller.quorum.voters=100@controller1:9093,101@controller2:9093,102@controller3:9093

# Migration settings
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181
zookeeper.metadata.migration.enable=true

log.dirs=/var/kafka/controller-logs
EOF

# Format storage with the SAME cluster ID from ZooKeeper
kafka-storage.sh format \
  -t <cluster-id-from-zookeeper> \
  -c controller-migration.properties

# Start controllers
kafka-server-start.sh controller-migration.properties
```

#### Phase 2: Reconfigure and Rolling-Restart Brokers

Add the following to each broker's `server.properties`:

```properties
# Add controller quorum info
controller.quorum.voters=100@controller1:9093,101@controller2:9093,102@controller3:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=...,CONTROLLER:PLAINTEXT

# Enable migration
zookeeper.metadata.migration.enable=true

# Keep existing zookeeper.connect
```

Rolling restart each broker one at a time.

#### Phase 3: Verify Migration

```bash
# Check that all metadata has been migrated
kafka-metadata.sh --bootstrap-server localhost:9092 --describe --status

# Verify topics and partitions match
kafka-topics.sh --describe --bootstrap-server localhost:9092

# Verify ACLs if using them
kafka-acls.sh --list --bootstrap-server localhost:9092
```

#### Phase 4: Remove ZooKeeper Dependency

Remove from all configurations:
```properties
# REMOVE these lines
# zookeeper.connect=...
# zookeeper.metadata.migration.enable=true
```

Rolling restart all brokers, then rolling restart all controllers.

#### Phase 5: Decommission ZooKeeper

After confirming everything works without ZooKeeper for a sufficient observation period:

```bash
# Stop ZooKeeper nodes
# Remove ZooKeeper data and configuration
# Update monitoring to remove ZooKeeper checks
```

### Rollback Plan

If issues arise during migration, you can roll back:

1. **During Phase 2 (bridge mode):** Simply remove the controller quorum config from broker properties and restart. Brokers will continue using ZooKeeper only.
2. **After Phase 4 (ZK removed):** Re-add `zookeeper.connect` to broker configs and restart. Metadata is still in ZooKeeper during the migration window.
3. **After Phase 5 (ZK decommissioned):** This is the point of no return. Ensure thorough testing before reaching this phase.

---

## Tear Down

```bash
# Single node
docker compose -f docker-compose-kraft-single.yml down -v

# Combined mode cluster
docker compose -f docker-compose-kraft-combined.yml down -v

# Isolated mode cluster
docker compose -f docker-compose-kraft-isolated.yml down -v

# Local (non-Docker) installation
rm -rf /tmp/kraft-combined-logs
```
