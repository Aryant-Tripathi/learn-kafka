# Module 04 - Implementation Guide: Exploring Kafka Internals Hands-On

> **Module Type:** Hands-on exploration (no application code)
>
> This guide walks you through inspecting Kafka's internals using CLI tools, Docker exec, and JMX metrics. You will physically see the data structures described in EXPLANATION.md.

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Inspecting Log Segments on Disk](#2-inspecting-log-segments-on-disk)
3. [Using kafka-dump-log.sh](#3-using-kafka-dump-logsh)
4. [Inspecting Log Directories with kafka-log-dirs.sh](#4-inspecting-log-directories-with-kafka-log-dirssh)
5. [JMX Metrics for Broker Internals](#5-jmx-metrics-for-broker-internals)
6. [Experimenting with Replication](#6-experimenting-with-replication)
7. [Observing ISR Changes](#7-observing-isr-changes)
8. [Triggering and Observing Leader Election](#8-triggering-and-observing-leader-election)
9. [Exploring __consumer_offsets](#9-exploring-__consumer_offsets)

---

## 1. Prerequisites

You need the multi-broker Kafka cluster from the course's `docker-compose.yml`. If you have been using a single-broker setup, update to at least 3 brokers for replication experiments.

```yaml
# Ensure your docker-compose.yml has at least 3 brokers.
# Example broker service (repeat for kafka-1, kafka-2, kafka-3):
services:
  kafka-1:
    image: confluentinc/cp-kafka:7.6.0
    container_name: kafka-1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-1:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_LOG_DIRS: /var/lib/kafka/data
      # ... (other KRaft or ZK config)
    volumes:
      - kafka-1-data:/var/lib/kafka/data
```

Start the cluster:

```bash
docker compose up -d
```

Create a test topic with replication:

```bash
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --create --topic internals-lab \
  --partitions 3 --replication-factor 3
```

Produce some test data:

```bash
# Produce 1000 messages with keys
docker exec kafka-1 bash -c '
  for i in $(seq 1 1000); do
    echo "key-$((i % 10)):message-$i"
  done | kafka-console-producer --bootstrap-server kafka-1:29092 \
    --topic internals-lab \
    --property parse.key=true \
    --property key.separator=:
'
```

---

## 2. Inspecting Log Segments on Disk

### 2.1 Finding the Data Directory

```bash
# Enter the broker container
docker exec -it kafka-1 bash

# Navigate to the Kafka data directory
ls /var/lib/kafka/data/
```

You should see directories like:

```
internals-lab-0/
internals-lab-1/
internals-lab-2/
__consumer_offsets-0/
__consumer_offsets-1/
...
```

### 2.2 Examining a Partition Directory

```bash
ls -la /var/lib/kafka/data/internals-lab-0/
```

Expected output:

```
-rw-r--r-- 1 appuser appuser 10485760 ... 00000000000000000000.index
-rw-r--r-- 1 appuser appuser    53291 ... 00000000000000000000.log
-rw-r--r-- 1 appuser appuser 10485756 ... 00000000000000000000.timeindex
-rw-r--r-- 1 appuser appuser        8 ... leader-epoch-checkpoint
-rw-r--r-- 1 appuser appuser       43 ... partition.metadata
```

```mermaid
flowchart TD
    subgraph Explore["What you'll see on disk"]
        DIR["internals-lab-0/"]
        LOG[".log file<br/>Actual message data<br/>(likely small since we<br/>only wrote 1000 msgs)"]
        IDX[".index file<br/>Pre-allocated to 10 MB<br/>(sparse offset index)"]
        TDX[".timeindex file<br/>Pre-allocated to 10 MB<br/>(sparse time index)"]
        LEP["leader-epoch-checkpoint<br/>Leader epoch history"]
        PM["partition.metadata<br/>Topic ID"]

        DIR --> LOG
        DIR --> IDX
        DIR --> TDX
        DIR --> LEP
        DIR --> PM
    end
```

### 2.3 Examining File Sizes and Pre-allocation

Notice that `.index` and `.timeindex` files are pre-allocated to 10 MB (`log.index.size.max.bytes` default). This pre-allocation avoids filesystem fragmentation. The files are memory-mapped (mmap), so the OS only loads the actually-used portion into memory.

```bash
# Check actual data vs allocated size
# The .log file size reflects actual data
# The .index file is pre-allocated
ls -la /var/lib/kafka/data/internals-lab-0/00000000000000000000.*
```

### 2.4 Reading the leader-epoch-checkpoint

```bash
cat /var/lib/kafka/data/internals-lab-0/leader-epoch-checkpoint
```

Expected output:

```
0           <-- format version
1           <-- number of entries
0 0         <-- leader_epoch start_offset
```

This means: leader epoch 0 started at offset 0. If leadership changes, you will see additional lines.

### 2.5 Reading partition.metadata

```bash
cat /var/lib/kafka/data/internals-lab-0/partition.metadata
```

This contains the topic's unique ID (UUID), introduced to support KRaft mode and topic deletion.

---

## 3. Using kafka-dump-log.sh

`kafka-dump-log.sh` is the essential tool for inspecting the raw contents of log segments.

### 3.1 Dumping the .log File (Record Batches)

```bash
docker exec kafka-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-lab-0/00000000000000000000.log \
  --print-data-log
```

Expected output (truncated):

```
Dumping /var/lib/kafka/data/internals-lab-0/00000000000000000000.log
Log starting offset: 0
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: -1 lastSequence: -1
  producerId: -1 producerEpoch: -1 partitionLeaderEpoch: 0
  isTransactional: false isControlBatch: false deleteHorizonMs: OptionalLong.empty
  position: 0 CreateTime: 1711632000000 size: 79 magic: 2
  compresscodec: none crc: 1234567890 isvalid: true
| offset: 0 CreateTime: 1711632000000 keySize: 5 valueSize: 10 sequence: -1
  headerKeys: [] key: key-1 payload: message-1
baseOffset: 1 lastOffset: 1 count: 1 ...
```

**Key fields to observe:**

| Field | Meaning |
|-------|---------|
| `baseOffset` / `lastOffset` | Range of offsets in this batch. |
| `count` | Number of records in the batch. |
| `partitionLeaderEpoch` | Which leader epoch wrote this batch. |
| `isTransactional` | Whether this batch is part of a transaction. |
| `position` | Byte position in the file. |
| `CreateTime` | Timestamp (millis since epoch). |
| `compresscodec` | Compression type (none, gzip, snappy, lz4, zstd). |
| `magic` | Record format version (2 = current). |

### 3.2 Dumping the .index File

```bash
docker exec kafka-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-lab-0/00000000000000000000.index
```

Expected output:

```
Dumping /var/lib/kafka/data/internals-lab-0/00000000000000000000.index
offset: 0 position: 0
offset: 42 position: 4096
offset: 87 position: 8192
...
```

This shows the sparse offset-to-position mapping. Entries are created every `log.index.interval.bytes` (4096 bytes by default).

### 3.3 Dumping the .timeindex File

```bash
docker exec kafka-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-lab-0/00000000000000000000.timeindex
```

Expected output:

```
Dumping /var/lib/kafka/data/internals-lab-0/00000000000000000000.timeindex
timestamp: 1711632000000 offset: 0
timestamp: 1711632001000 offset: 42
timestamp: 1711632002000 offset: 87
...
```

### 3.4 Verifying Index Integrity

```bash
docker exec kafka-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-lab-0/00000000000000000000.index \
  --verify-index-only
```

This checks that the index entries are valid and sorted. Useful for diagnosing corruption.

```mermaid
flowchart TD
    subgraph DumpCommands["kafka-dump-log.sh commands"]
        CMD1["--print-data-log<br/>Shows full record details<br/>including key and value"]
        CMD2["--files *.index<br/>Dumps sparse offset index"]
        CMD3["--files *.timeindex<br/>Dumps timestamp index"]
        CMD4["--verify-index-only<br/>Validates index integrity"]
        CMD5["--deep-iteration<br/>Decompresses batches for<br/>detailed inspection"]
    end
```

### 3.5 Deep Iteration (for Compressed Data)

If your topic uses compression:

```bash
docker exec kafka-1 kafka-dump-log \
  --files /var/lib/kafka/data/internals-lab-0/00000000000000000000.log \
  --print-data-log \
  --deep-iteration
```

The `--deep-iteration` flag decompresses record batches so you can see individual records within compressed batches.

---

## 4. Inspecting Log Directories with kafka-log-dirs.sh

`kafka-log-dirs.sh` provides a high-level view of disk usage across all brokers without needing to exec into containers.

### 4.1 Describe All Log Directories

```bash
docker exec kafka-1 kafka-log-dirs \
  --bootstrap-server kafka-1:29092 \
  --describe
```

Expected output (JSON):

```json
{
  "version": 1,
  "brokers": [
    {
      "broker": 1,
      "logDirs": [
        {
          "logDir": "/var/lib/kafka/data",
          "error": null,
          "partitions": [
            {
              "partition": "internals-lab-0",
              "size": 53291,
              "offsetLag": 0,
              "isFuture": false
            },
            ...
          ]
        }
      ]
    },
    ...
  ]
}
```

### 4.2 Filter by Topic

```bash
docker exec kafka-1 kafka-log-dirs \
  --bootstrap-server kafka-1:29092 \
  --describe \
  --topic-list internals-lab
```

### 4.3 Check for Replication Lag

Look at the `offsetLag` field. For followers, a non-zero lag means they are behind the leader.

```mermaid
flowchart LR
    subgraph LogDirsOutput["kafka-log-dirs output"]
        B1["Broker 1<br/>internals-lab-0: 53KB, lag=0<br/>internals-lab-1: 48KB, lag=0<br/>internals-lab-2: 51KB, lag=0"]
        B2["Broker 2<br/>internals-lab-0: 53KB, lag=0<br/>internals-lab-1: 48KB, lag=0<br/>internals-lab-2: 51KB, lag=0"]
        B3["Broker 3<br/>internals-lab-0: 53KB, lag=0<br/>internals-lab-1: 48KB, lag=0<br/>internals-lab-2: 51KB, lag=0"]
    end
```

---

## 5. JMX Metrics for Broker Internals

Kafka exposes thousands of JMX metrics. Here are the most relevant for understanding internals.

### 5.1 Enabling JMX

Add to your Docker broker configuration:

```yaml
environment:
  KAFKA_JMX_PORT: 9999
  KAFKA_JMX_HOSTNAME: kafka-1
```

Or set the environment variable:

```bash
KAFKA_OPTS="-Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false"
```

### 5.2 Key Metrics to Monitor

#### Request Processing Metrics

| JMX MBean | What It Tells You |
|-----------|------------------|
| `kafka.network:type=RequestMetrics,name=RequestsPerSec,request=Produce` | Rate of produce requests. |
| `kafka.network:type=RequestMetrics,name=RequestsPerSec,request=FetchConsumer` | Rate of consumer fetch requests. |
| `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce` | End-to-end produce latency. |
| `kafka.network:type=RequestMetrics,name=RequestQueueTimeMs,request=Produce` | Time spent waiting in the request queue. High values = need more I/O threads. |
| `kafka.network:type=RequestMetrics,name=LocalTimeMs,request=Produce` | Time spent on local I/O (disk write). |
| `kafka.network:type=RequestMetrics,name=RemoteTimeMs,request=Produce` | Time waiting for followers (purgatory time for acks=all). |
| `kafka.network:type=RequestMetrics,name=ResponseQueueTimeMs,request=Produce` | Time spent in the response queue. High values = need more network threads. |
| `kafka.network:type=RequestMetrics,name=ResponseSendTimeMs,request=Produce` | Time to send the response over the network. |

```mermaid
flowchart LR
    subgraph RequestLatencyBreakdown["Produce Request Latency Breakdown"]
        RQT["RequestQueueTimeMs<br/>(waiting for I/O thread)"]
        LT["LocalTimeMs<br/>(disk write)"]
        RT["RemoteTimeMs<br/>(waiting for ISR)"]
        RQUT["ResponseQueueTimeMs<br/>(waiting for network thread)"]
        RST["ResponseSendTimeMs<br/>(sending over network)"]

        RQT --> LT --> RT --> RQUT --> RST
    end
```

**TotalTimeMs = RequestQueueTimeMs + LocalTimeMs + RemoteTimeMs + ResponseQueueTimeMs + ResponseSendTimeMs**

This breakdown is essential for diagnosing bottlenecks:
- High `RequestQueueTimeMs` -> increase `num.io.threads`.
- High `LocalTimeMs` -> disk is slow.
- High `RemoteTimeMs` -> followers are slow or too many ISR members.
- High `ResponseQueueTimeMs` -> increase `num.network.threads`.

#### Replication Metrics

| JMX MBean | What It Tells You |
|-----------|------------------|
| `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` | Number of partitions with fewer ISR members than the replication factor. Should be 0. |
| `kafka.server:type=ReplicaManager,name=IsrShrinksPerSec` | Rate of ISR shrinks. Spikes indicate follower issues. |
| `kafka.server:type=ReplicaManager,name=IsrExpandsPerSec` | Rate of ISR expansions. Should follow shrinks during recovery. |
| `kafka.server:type=ReplicaManager,name=LeaderCount` | Number of partitions this broker is leading. |
| `kafka.server:type=ReplicaFetcherManager,name=MaxLag,clientId=Replica` | Maximum lag in messages for any follower. |

#### Purgatory Metrics

| JMX MBean | What It Tells You |
|-----------|------------------|
| `kafka.server:type=DelayedOperationPurgatory,name=PurgatorySize,delayedOperation=Produce` | Number of delayed produce operations waiting for ISR acknowledgment. |
| `kafka.server:type=DelayedOperationPurgatory,name=PurgatorySize,delayedOperation=Fetch` | Number of delayed fetch operations waiting for data. |

#### Log Metrics

| JMX MBean | What It Tells You |
|-----------|------------------|
| `kafka.log:type=LogFlushStats,name=LogFlushRateAndTimeMs` | Rate and time of log flushes to disk. |
| `kafka.log:type=Log,name=Size,topic=*,partition=*` | Size of each partition's log. |
| `kafka.log:type=Log,name=NumLogSegments,topic=*,partition=*` | Number of segments per partition. |

### 5.3 Querying JMX Metrics (Using jmxterm)

```bash
# If jmxterm is available in the container:
docker exec -it kafka-1 bash
java -jar /path/to/jmxterm.jar -l localhost:9999

# Query under-replicated partitions
> get -b kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions Value

# Query request queue time
> get -b kafka.network:type=RequestMetrics,name=RequestQueueTimeMs,request=Produce Mean
```

Alternatively, use a monitoring stack (Prometheus + JMX Exporter + Grafana) for visualization.

---

## 6. Experimenting with Replication

### 6.1 Describe Topic to See Replica Assignment

```bash
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --describe --topic internals-lab
```

Expected output:

```
Topic: internals-lab    TopicId: abc123    PartitionCount: 3    ReplicationFactor: 3
  Topic: internals-lab    Partition: 0    Leader: 1    Replicas: 1,2,3    Isr: 1,2,3
  Topic: internals-lab    Partition: 1    Leader: 2    Replicas: 2,3,1    Isr: 2,3,1
  Topic: internals-lab    Partition: 2    Leader: 3    Replicas: 3,1,2    Isr: 3,1,2
```

```mermaid
flowchart TD
    subgraph TopicDescription["internals-lab: 3 partitions, RF=3"]
        subgraph P0["Partition 0"]
            P0L["Broker 1: LEADER"]
            P0F1["Broker 2: Follower (ISR)"]
            P0F2["Broker 3: Follower (ISR)"]
        end
        subgraph P1["Partition 1"]
            P1L["Broker 2: LEADER"]
            P1F1["Broker 3: Follower (ISR)"]
            P1F2["Broker 1: Follower (ISR)"]
        end
        subgraph P2["Partition 2"]
            P2L["Broker 3: LEADER"]
            P2F1["Broker 1: Follower (ISR)"]
            P2F2["Broker 2: Follower (ISR)"]
        end
    end

    style P0L fill:#4caf50,color:#fff
    style P1L fill:#4caf50,color:#fff
    style P2L fill:#4caf50,color:#fff
```

### 6.2 Verify Data Exists on All Replicas

```bash
# Check that the same partition directory exists on all brokers
docker exec kafka-1 ls /var/lib/kafka/data/internals-lab-0/
docker exec kafka-2 ls /var/lib/kafka/data/internals-lab-0/
docker exec kafka-3 ls /var/lib/kafka/data/internals-lab-0/
```

All three should show the same files (possibly with slightly different sizes due to timing).

### 6.3 Compare Log File Sizes Across Replicas

```bash
# Leader and followers should have approximately the same .log file sizes
docker exec kafka-1 ls -la /var/lib/kafka/data/internals-lab-0/00000000000000000000.log
docker exec kafka-2 ls -la /var/lib/kafka/data/internals-lab-0/00000000000000000000.log
docker exec kafka-3 ls -la /var/lib/kafka/data/internals-lab-0/00000000000000000000.log
```

---

## 7. Observing ISR Changes

### 7.1 Watching ISR in Real Time

Open two terminal windows.

**Terminal 1: Continuous topic describe**

```bash
# Watch ISR changes every 2 seconds
watch -n 2 'docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --describe --topic internals-lab'
```

**Terminal 2: Stop a broker to trigger ISR shrink**

```bash
# Stop broker 3
docker stop kafka-3
```

### 7.2 Expected Observations

```mermaid
sequenceDiagram
    participant You
    participant Broker3
    participant Controller
    participant TopicDescribe

    You->>Broker3: docker stop kafka-3
    Note over Broker3: Container stops
    Note over Controller: Detects Broker 3 failure<br/>(after session timeout)
    Controller->>Controller: Remove Broker 3 from ISR<br/>for all affected partitions
    Controller->>Controller: Elect new leaders if needed
    You->>TopicDescribe: kafka-topics --describe
    Note over TopicDescribe: ISR lists no longer<br/>include Broker 3
```

After stopping Broker 3, you should see:

```
Topic: internals-lab    Partition: 0    Leader: 1    Replicas: 1,2,3    Isr: 1,2
Topic: internals-lab    Partition: 1    Leader: 2    Replicas: 2,3,1    Isr: 2,1
Topic: internals-lab    Partition: 2    Leader: 1    Replicas: 3,1,2    Isr: 1,2   <-- NEW LEADER!
```

Notice:
- Partition 2 had Broker 3 as leader. A new leader was elected (Broker 1 or 2).
- ISR lists for all partitions no longer include Broker 3.

### 7.3 Restart and Observe ISR Expansion

```bash
# Restart broker 3
docker start kafka-3

# Wait a few seconds, then describe
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --describe --topic internals-lab
```

You should see Broker 3 gradually re-appear in the ISR lists as it catches up with replication.

### 7.4 Check the leader-epoch-checkpoint After Leader Change

```bash
docker exec kafka-1 cat /var/lib/kafka/data/internals-lab-2/leader-epoch-checkpoint
```

You should now see a new epoch entry:

```
0
2
0 0
1 335
```

This means: epoch 0 started at offset 0, epoch 1 (new leader) started at offset 335.

---

## 8. Triggering and Observing Leader Election

### 8.1 Preferred Leader Election

Kafka assigns a "preferred leader" for each partition (the first broker in the replica list). After a failover, the leader may not be the preferred leader.

```bash
# Check current leaders
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --describe --topic internals-lab
```

If Partition 2 has Leader=1 but Replicas=3,1,2, then Broker 3 is the preferred leader but not the current leader.

```bash
# Trigger preferred leader election
docker exec kafka-1 kafka-leader-election --bootstrap-server kafka-1:29092 \
  --election-type preferred \
  --topic internals-lab \
  --partition 2
```

### 8.2 Unclean Leader Election (Dangerous -- Lab Only)

To demonstrate unclean leader election:

```bash
# Create a topic with RF=1 for this experiment (or use RF=3 with all ISR down)
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --create --topic unclean-test \
  --partitions 1 --replication-factor 3 \
  --config unclean.leader.election.enable=true

# Produce some data
docker exec kafka-1 bash -c '
  echo "test-message-1
test-message-2
test-message-3" | kafka-console-producer --bootstrap-server kafka-1:29092 \
    --topic unclean-test
'

# Stop two brokers (leaving only one that may be out of sync)
docker stop kafka-2 kafka-3

# Produce more data (only to broker 1, the leader)
docker exec kafka-1 bash -c '
  echo "only-on-leader-1
only-on-leader-2" | kafka-console-producer --bootstrap-server kafka-1:29092 \
    --topic unclean-test --request-required-acks 1
'

# Now stop broker 1 and start broker 2
docker stop kafka-1
docker start kafka-2

# Broker 2 may become leader via unclean election
# The messages "only-on-leader-1" and "only-on-leader-2" are LOST
docker exec kafka-2 kafka-topics --bootstrap-server kafka-2:29092 \
  --describe --topic unclean-test
```

### 8.3 Cleanup

```bash
# Start all brokers back
docker start kafka-1 kafka-2 kafka-3

# Delete test topic
docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 \
  --delete --topic unclean-test
```

---

## 9. Exploring __consumer_offsets

### 9.1 Create a Consumer Group

```bash
# Consume some messages to create a consumer group
docker exec kafka-1 kafka-console-consumer --bootstrap-server kafka-1:29092 \
  --topic internals-lab \
  --group internals-lab-group \
  --from-beginning \
  --max-messages 100
```

### 9.2 Describe the Consumer Group

```bash
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 \
  --describe --group internals-lab-group
```

Expected output:

```
GROUP               TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
internals-lab-group internals-lab   0          112             335             223
internals-lab-group internals-lab   1          98              330             232
internals-lab-group internals-lab   2          105             335             230
```

### 9.3 Read __consumer_offsets (Advanced)

```bash
# This reads the raw __consumer_offsets topic
docker exec kafka-1 kafka-console-consumer --bootstrap-server kafka-1:29092 \
  --topic __consumer_offsets \
  --from-beginning \
  --max-messages 20 \
  --formatter "kafka.coordinator.group.GroupMetadataManager\$OffsetsMessageFormatter"
```

Expected output (offset commits):

```
[internals-lab-group,internals-lab,0]::OffsetAndMetadata(offset=112, ...)
[internals-lab-group,internals-lab,1]::OffsetAndMetadata(offset=98, ...)
[internals-lab-group,internals-lab,2]::OffsetAndMetadata(offset=105, ...)
```

### 9.4 Find Which Partition of __consumer_offsets Stores Your Group

```bash
# The partition is: abs(hash(group.id)) % 50
# You can find it by checking which coordinator broker handles your group
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 \
  --describe --group internals-lab-group --state
```

The output will show the coordinator broker. The `__consumer_offsets` partition that stores your group's offsets is the one led by that broker.

```mermaid
flowchart TD
    GID["group.id = 'internals-lab-group'"]
    HASH["hash(group.id) mod 50"]
    PART["__consumer_offsets<br/>partition N"]
    COORD["Leader of partition N<br/>= Group Coordinator"]

    GID --> HASH --> PART --> COORD
```

---

## Exploration Checklist

Use this checklist to verify you have completed all hands-on exercises:

- [ ] Listed and inspected files in a partition directory (`.log`, `.index`, `.timeindex`)
- [ ] Used `kafka-dump-log` to inspect record batches in a `.log` file
- [ ] Used `kafka-dump-log` to inspect entries in an `.index` file
- [ ] Used `kafka-dump-log` to inspect entries in a `.timeindex` file
- [ ] Used `kafka-log-dirs` to view disk usage across brokers
- [ ] Described a topic and understood the Replicas and ISR columns
- [ ] Stopped a broker and observed ISR shrink
- [ ] Restarted a broker and observed ISR expansion
- [ ] Observed leader election after a broker failure
- [ ] Checked `leader-epoch-checkpoint` before and after a leader change
- [ ] Triggered a preferred leader election
- [ ] Created a consumer group and described its offsets
- [ ] Read raw data from `__consumer_offsets`
- [ ] Identified which `__consumer_offsets` partition stores a given group

---

**Next:** Return to [EXPLANATION.md](./EXPLANATION.md) to review the theory behind everything you just observed.
