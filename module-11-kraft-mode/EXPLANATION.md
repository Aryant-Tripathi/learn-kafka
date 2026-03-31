# Module 11 - KRaft Mode (Kafka without ZooKeeper)

## Table of Contents

1. [Why KRaft? Problems with ZooKeeper](#why-kraft-problems-with-zookeeper)
2. [KRaft Architecture](#kraft-architecture)
3. [Metadata as a Kafka Log](#metadata-as-a-kafka-log)
4. [Controller Quorum and Raft Consensus](#controller-quorum-and-raft-consensus)
5. [KRaft vs ZooKeeper Comparison](#kraft-vs-zookeeper-comparison)
6. [Combined Mode vs Isolated Mode](#combined-mode-vs-isolated-mode)
7. [KRaft Configuration Deep Dive](#kraft-configuration-deep-dive)
8. [Controller Failover Process](#controller-failover-process)
9. [Quorum Controller Internals](#quorum-controller-internals)
10. [KRaft Metadata Log Structure](#kraft-metadata-log-structure)
11. [Migration from ZooKeeper to KRaft](#migration-from-zookeeper-to-kraft)
12. [Current Status and Roadmap](#current-status-and-roadmap)

---

## Why KRaft? Problems with ZooKeeper

Apache Kafka has relied on Apache ZooKeeper since its inception for metadata management, controller election, and cluster coordination. While ZooKeeper served Kafka well, it introduced significant operational and architectural challenges that became increasingly painful at scale.

### Problems with ZooKeeper Dependency

#### 1. Operational Complexity

Running Kafka required running **two separate distributed systems**: Kafka and ZooKeeper. Each had its own:
- Deployment process
- Monitoring and alerting
- Configuration management
- Upgrade procedure
- Failure modes

This doubled the operational burden and required expertise in both systems.

#### 2. Scalability Limits

ZooKeeper stores all metadata in memory. As clusters grew larger (more topics, partitions, brokers), ZooKeeper became the bottleneck:
- **Partition limits:** Clusters struggled beyond ~200,000 partitions
- **Metadata propagation:** When a controller loaded metadata from ZooKeeper, it could take minutes for large clusters
- **Watch notifications:** ZooKeeper watches for metadata changes became overwhelmed at scale

#### 3. Slow Controller Failover

When the Kafka controller broker failed, the new controller had to:
1. Be elected via ZooKeeper
2. Read ALL cluster metadata from ZooKeeper
3. Load it into memory
4. Resume operations

For large clusters, this could take **minutes**, during which no partition leadership changes could happen.

#### 4. Split-Brain Scenarios

The dual-system architecture created edge cases where Kafka and ZooKeeper could have inconsistent views of the cluster state, leading to split-brain scenarios.

#### 5. Security Complexity

Securing Kafka required securing both Kafka and ZooKeeper independently, with different security mechanisms and configurations.

```mermaid
graph TB
    subgraph "ZooKeeper-Based Kafka (Old)"
        subgraph "ZooKeeper Ensemble"
            ZK1[ZK Node 1]
            ZK2[ZK Node 2]
            ZK3[ZK Node 3]
        end

        subgraph "Kafka Cluster"
            B1[Broker 1<br/>Controller]
            B2[Broker 2]
            B3[Broker 3]
        end

        ZK1 <-->|"metadata + elections"| B1
        ZK2 <-->|"metadata"| B2
        ZK3 <-->|"metadata"| B3
        ZK1 <--> ZK2
        ZK2 <--> ZK3
    end

    OPS[Operations Team] -->|"Must manage TWO<br/>distributed systems"| ZK1
    OPS -->|"Different configs,<br/>different monitoring"| B1

    style ZK1 fill:#f44336,color:#fff
    style ZK2 fill:#f44336,color:#fff
    style ZK3 fill:#f44336,color:#fff
    style B1 fill:#2196F3,color:#fff
    style B2 fill:#2196F3,color:#fff
    style B3 fill:#2196F3,color:#fff
    style OPS fill:#FF9800,color:#fff
```

### The KRaft Solution

KRaft (**K**afka **Raft**) replaces ZooKeeper with a built-in consensus protocol based on the **Raft algorithm**. Metadata is stored as a Kafka log, and controller election is handled within Kafka itself.

```mermaid
graph TB
    subgraph "KRaft-Based Kafka (New)"
        subgraph "Controller Quorum"
            C1[Controller 1<br/>Active Leader]
            C2[Controller 2<br/>Standby Follower]
            C3[Controller 3<br/>Standby Follower]
        end

        subgraph "Broker Nodes"
            B1[Broker 1]
            B2[Broker 2]
            B3[Broker 3]
        end

        C1 <-->|"Raft replication"| C2
        C1 <-->|"Raft replication"| C3

        C1 -->|"metadata updates"| B1
        C1 -->|"metadata updates"| B2
        C1 -->|"metadata updates"| B3
    end

    OPS[Operations Team] -->|"ONE system to manage"| C1

    style C1 fill:#4CAF50,color:#fff
    style C2 fill:#8BC34A,color:#fff
    style C3 fill:#8BC34A,color:#fff
    style B1 fill:#2196F3,color:#fff
    style B2 fill:#2196F3,color:#fff
    style B3 fill:#2196F3,color:#fff
    style OPS fill:#FF9800,color:#fff
```

---

## KRaft Architecture

### Core Concept: Metadata as a Log

The fundamental insight of KRaft is: **Kafka is already a distributed log. Why not use Kafka's own log mechanism to store cluster metadata?**

In KRaft mode, all cluster metadata is stored in a special internal topic called `__cluster_metadata`. This topic uses the Raft consensus protocol for replication instead of Kafka's standard ISR-based replication.

### Architecture Components

```mermaid
graph TB
    subgraph "KRaft Cluster"
        subgraph "Controller Quorum"
            direction TB
            AC[Active Controller<br/>node.id=1<br/>Handles all writes]
            SC1[Standby Controller<br/>node.id=2<br/>Ready to take over]
            SC2[Standby Controller<br/>node.id=3<br/>Ready to take over]

            AC <-->|"Raft log replication"| SC1
            AC <-->|"Raft log replication"| SC2
        end

        ML[__cluster_metadata<br/>Metadata Log<br/>Replicated via Raft]

        AC --> ML
        SC1 --> ML
        SC2 --> ML

        subgraph "Broker Nodes"
            B1[Broker<br/>node.id=4]
            B2[Broker<br/>node.id=5]
            B3[Broker<br/>node.id=6]
        end

        ML -->|"Metadata fetch"| B1
        ML -->|"Metadata fetch"| B2
        ML -->|"Metadata fetch"| B3
    end

    style AC fill:#4CAF50,color:#fff
    style SC1 fill:#8BC34A,color:#fff
    style SC2 fill:#8BC34A,color:#fff
    style ML fill:#FF9800,color:#fff
    style B1 fill:#2196F3,color:#fff
    style B2 fill:#2196F3,color:#fff
    style B3 fill:#2196F3,color:#fff
```

### Node Roles

| Role | `process.roles` | Responsibility |
|------|-----------------|---------------|
| Controller | `controller` | Manages cluster metadata, handles metadata writes, participates in Raft quorum |
| Broker | `broker` | Handles client requests (produce/consume), stores data, fetches metadata from controllers |
| Combined | `broker,controller` | Acts as both broker and controller (for small clusters) |

### Voter vs Observer

Within the controller quorum:

- **Voters:** Participate in Raft leader election and must acknowledge metadata writes. Typically 3 or 5 nodes for fault tolerance.
- **Observers:** Receive metadata updates but do NOT participate in elections or acknowledgments. Used for read scaling or geographic distribution.

Regular brokers are always **observers** of the metadata log -- they fetch metadata but do not participate in the controller quorum.

---

## Metadata as a Kafka Log

### The __cluster_metadata Topic

All cluster metadata is stored as records in the `__cluster_metadata` topic:

```mermaid
graph LR
    subgraph "__cluster_metadata Log"
        direction LR
        R1[Record 1<br/>TopicRecord<br/>topic=orders]
        R2[Record 2<br/>PartitionRecord<br/>partition=0, leader=1]
        R3[Record 3<br/>PartitionRecord<br/>partition=1, leader=2]
        R4[Record 4<br/>BrokerRegistration<br/>broker=3, online]
        R5[Record 5<br/>TopicRecord<br/>topic=users]
        R6[Record 6<br/>ConfigRecord<br/>retention.ms=86400000]
        R7[Record 7<br/>PartitionChangeRecord<br/>partition=0, leader=2]

        R1 --> R2 --> R3 --> R4 --> R5 --> R6 --> R7
    end

    style R1 fill:#4CAF50,color:#fff
    style R2 fill:#2196F3,color:#fff
    style R3 fill:#2196F3,color:#fff
    style R4 fill:#FF9800,color:#fff
    style R5 fill:#4CAF50,color:#fff
    style R6 fill:#9C27B0,color:#fff
    style R7 fill:#f44336,color:#fff
```

### Metadata Record Types

| Record Type | Content |
|-------------|---------|
| `RegisterBrokerRecord` | Broker registration (ID, endpoints, rack) |
| `UnregisterBrokerRecord` | Broker deregistration |
| `TopicRecord` | Topic creation (name, UUID) |
| `PartitionRecord` | Partition assignment (replicas, leader, ISR) |
| `PartitionChangeRecord` | Partition state changes |
| `ConfigRecord` | Configuration changes |
| `AccessControlEntryRecord` | ACL changes |
| `RemoveAccessControlEntryRecord` | ACL removals |
| `ProducerIdsRecord` | Producer ID assignments |
| `FeatureLevelRecord` | Feature flag changes |
| `ClientQuotaRecord` | Client quota configuration |
| `FenceBrokerRecord` | Broker fencing |
| `UnfenceBrokerRecord` | Broker unfencing |
| `NoOpRecord` | Empty record for leader identification |

### Advantages of Metadata-as-Log

1. **Instant failover:** Standby controllers already have the complete metadata log. No need to reload from ZooKeeper.
2. **Event sourcing:** The complete history of all metadata changes is preserved in the log.
3. **Snapshot + replay:** Controllers periodically create snapshots of the metadata state. On startup, they load the latest snapshot and replay subsequent log records.
4. **Consistent reads:** All nodes can read metadata at a specific offset, guaranteeing consistency.
5. **No separate system:** Metadata storage uses the same battle-tested log infrastructure as data storage.

### Metadata Snapshots

To prevent the metadata log from growing unboundedly, controllers periodically create **snapshots**:

```mermaid
graph LR
    subgraph "Metadata Log"
        S1[Snapshot<br/>at offset 1000<br/>Complete state]
        R1001[Record 1001]
        R1002[Record 1002]
        R1003[Record 1003]
        S2[Snapshot<br/>at offset 2000<br/>Complete state]
        R2001[Record 2001]
        R2002[Record 2002]

        S1 --> R1001 --> R1002 --> R1003 -->|"..."| S2 --> R2001 --> R2002
    end

    subgraph "Controller Startup"
        LOAD[Load latest snapshot<br/>offset 2000]
        REPLAY[Replay records<br/>2001, 2002, ...]
        READY[Controller ready!]

        LOAD --> REPLAY --> READY
    end

    S2 -.-> LOAD

    style S1 fill:#FF9800,color:#fff
    style S2 fill:#FF9800,color:#fff
    style READY fill:#4CAF50,color:#fff
```

---

## Controller Quorum and Raft Consensus

### The Raft Algorithm in KRaft

KRaft uses a variant of the Raft consensus algorithm to maintain the metadata log consistently across controller nodes.

#### Key Raft Concepts

| Concept | Description |
|---------|-------------|
| **Leader** | The active controller that handles all metadata writes |
| **Follower** | Standby controllers that replicate the leader's log |
| **Term** | A logical clock that increments with each new leader election |
| **Log** | The ordered sequence of metadata records |
| **Committed** | A record is committed when a majority of voters have replicated it |
| **Vote** | Each node votes for at most one candidate per term |

### Leader Election Process

```mermaid
sequenceDiagram
    participant C1 as Controller 1<br/>(Leader)
    participant C2 as Controller 2<br/>(Follower)
    participant C3 as Controller 3<br/>(Follower)

    Note over C1,C3: Normal Operation (Term 1)
    C1->>C2: AppendEntries (metadata records)
    C1->>C3: AppendEntries (metadata records)
    C2->>C1: Acknowledge
    C3->>C1: Acknowledge

    Note over C1: Controller 1 crashes!
    C1--xC2: No heartbeat

    Note over C2,C3: Election Timeout Triggers
    C2->>C2: Become Candidate (Term 2)
    C2->>C3: RequestVote (Term 2)
    C3->>C2: VoteGranted (Term 2)

    Note over C2: C2 has majority (self + C3 = 2/3)
    C2->>C2: Become Leader (Term 2)

    C2->>C3: AppendEntries (new leader)
    Note over C2,C3: Normal operation resumes

    Note over C1: Controller 1 recovers
    C1->>C2: Discovers new leader
    C1->>C1: Become Follower (Term 2)
    C2->>C1: AppendEntries (catch up)
```

### Quorum Sizes

| Quorum Size | Fault Tolerance | Recommended For |
|-------------|-----------------|-----------------|
| 1 controller | 0 failures | Development only |
| 3 controllers | 1 failure | Standard production |
| 5 controllers | 2 failures | Large/critical clusters |

**Formula:** A quorum of `N` controllers can tolerate `(N-1)/2` failures.

### How Metadata Writes Work

```mermaid
sequenceDiagram
    participant Client as Admin Client
    participant AC as Active Controller<br/>(Leader)
    participant SC1 as Standby Controller 1
    participant SC2 as Standby Controller 2
    participant B as Brokers

    Client->>AC: CreateTopic(orders, partitions=3)
    AC->>AC: Create TopicRecord + PartitionRecords
    AC->>AC: Append to local log

    par Replicate to quorum
        AC->>SC1: AppendEntries (new records)
        AC->>SC2: AppendEntries (new records)
    end

    SC1->>AC: Acknowledge
    Note over AC: Majority achieved (self + SC1 = 2/3)
    AC->>AC: Mark records as committed

    AC->>Client: TopicCreated(success)

    Note over AC,B: Brokers fetch committed metadata
    B->>AC: MetadataFetch (from last known offset)
    AC->>B: New records (TopicRecord, PartitionRecords)
    B->>B: Apply metadata updates
```

---

## KRaft vs ZooKeeper Comparison

### Side-by-Side Architecture

```mermaid
graph TB
    subgraph "ZooKeeper Mode"
        ZK1[ZK1] <--> ZK2[ZK2]
        ZK2 <--> ZK3[ZK3]
        ZK3 <--> ZK1

        ZB1[Broker 1<br/>Controller] <--> ZK1
        ZB2[Broker 2] <--> ZK2
        ZB3[Broker 3] <--> ZK3

        ZB1 <-->|"ISR updates"| ZB2
        ZB2 <-->|"ISR updates"| ZB3
    end

    subgraph "KRaft Mode"
        KC1[Controller 1<br/>Leader] <-->|Raft| KC2[Controller 2]
        KC1 <-->|Raft| KC3[Controller 3]

        KB1[Broker 1] -->|fetch| KC1
        KB2[Broker 2] -->|fetch| KC1
        KB3[Broker 3] -->|fetch| KC1
    end

    style ZK1 fill:#f44336,color:#fff
    style ZK2 fill:#f44336,color:#fff
    style ZK3 fill:#f44336,color:#fff
    style KC1 fill:#4CAF50,color:#fff
    style KC2 fill:#8BC34A,color:#fff
    style KC3 fill:#8BC34A,color:#fff
```

### Detailed Comparison

| Aspect | ZooKeeper Mode | KRaft Mode |
|--------|---------------|------------|
| **Systems to manage** | 2 (Kafka + ZooKeeper) | 1 (Kafka only) |
| **Metadata storage** | ZooKeeper znodes (in-memory tree) | Kafka log (`__cluster_metadata`) |
| **Controller election** | ZooKeeper ephemeral nodes | Raft leader election |
| **Controller failover** | Seconds to minutes (must reload metadata) | Sub-second (metadata already replicated) |
| **Max partitions** | ~200K (ZK memory limit) | Millions (log-based, not memory-bound) |
| **Metadata propagation** | Push via ZK watches + controller RPCs | Pull-based (brokers fetch from log) |
| **Split-brain risk** | Possible (ZK + Kafka disagree) | Eliminated (single source of truth) |
| **Security** | Must secure ZK separately | Unified security model |
| **Monitoring** | Two sets of metrics | Single set of metrics |
| **Upgrade complexity** | Coordinate ZK + Kafka versions | Single component upgrade |
| **Resource usage** | Extra JVMs for ZooKeeper | Fewer total JVMs |

### Performance Improvements

```mermaid
graph LR
    subgraph "Controller Failover Time"
        ZKF[ZooKeeper Mode<br/>10-120 seconds<br/>depending on cluster size]
        KF[KRaft Mode<br/>Sub-second<br/>regardless of cluster size]
    end

    subgraph "Partition Scalability"
        ZKP[ZooKeeper Mode<br/>~200K partitions max<br/>ZK memory bottleneck]
        KP[KRaft Mode<br/>Millions of partitions<br/>Log-based storage]
    end

    subgraph "Topic Creation Latency"
        ZKT[ZooKeeper Mode<br/>Higher latency<br/>Multiple ZK round trips]
        KT[KRaft Mode<br/>Lower latency<br/>Single Raft write]
    end

    style ZKF fill:#f44336,color:#fff
    style KF fill:#4CAF50,color:#fff
    style ZKP fill:#f44336,color:#fff
    style KP fill:#4CAF50,color:#fff
    style ZKT fill:#f44336,color:#fff
    style KT fill:#4CAF50,color:#fff
```

---

## Combined Mode vs Isolated Mode

KRaft supports two deployment topologies defined by the `process.roles` configuration.

### Combined Mode

In combined mode, a node acts as **both broker and controller** simultaneously.

```properties
process.roles=broker,controller
```

```mermaid
graph TB
    subgraph "Combined Mode (3-node cluster)"
        N1[Node 1<br/>process.roles=broker,controller<br/>Controller Leader + Broker]
        N2[Node 2<br/>process.roles=broker,controller<br/>Controller Follower + Broker]
        N3[Node 3<br/>process.roles=broker,controller<br/>Controller Follower + Broker]

        N1 <-->|"Raft + data"| N2
        N2 <-->|"Raft + data"| N3
        N3 <-->|"Raft + data"| N1
    end

    P[Producers] --> N1
    P --> N2
    P --> N3

    C[Consumers] --> N1
    C --> N2
    C --> N3

    style N1 fill:#9C27B0,color:#fff
    style N2 fill:#9C27B0,color:#fff
    style N3 fill:#9C27B0,color:#fff
```

**Use when:**
- Small clusters (3-5 nodes)
- Development and testing
- Resource-constrained environments
- Simplicity is a priority

**Drawback:** Controller work (metadata management) competes with broker work (data handling) for CPU, memory, and disk I/O on the same node.

### Isolated Mode

In isolated mode, controller and broker roles run on **separate nodes**.

```properties
# Controller nodes
process.roles=controller

# Broker nodes
process.roles=broker
```

```mermaid
graph TB
    subgraph "Isolated Mode"
        subgraph "Controller Nodes (Lightweight)"
            C1[Controller 1<br/>process.roles=controller]
            C2[Controller 2<br/>process.roles=controller]
            C3[Controller 3<br/>process.roles=controller]

            C1 <-->|Raft| C2
            C2 <-->|Raft| C3
        end

        subgraph "Broker Nodes (Data-Heavy)"
            B1[Broker 1<br/>process.roles=broker]
            B2[Broker 2<br/>process.roles=broker]
            B3[Broker 3<br/>process.roles=broker]
            B4[Broker 4<br/>process.roles=broker]
            B5[Broker 5<br/>process.roles=broker]
        end

        C1 -->|metadata| B1
        C1 -->|metadata| B2
        C1 -->|metadata| B3
        C1 -->|metadata| B4
        C1 -->|metadata| B5
    end

    style C1 fill:#4CAF50,color:#fff
    style C2 fill:#8BC34A,color:#fff
    style C3 fill:#8BC34A,color:#fff
    style B1 fill:#2196F3,color:#fff
    style B2 fill:#2196F3,color:#fff
    style B3 fill:#2196F3,color:#fff
    style B4 fill:#2196F3,color:#fff
    style B5 fill:#2196F3,color:#fff
```

**Use when:**
- Large production clusters
- High throughput requirements
- Need independent scaling of controllers and brokers
- Controllers need different hardware specs than brokers

**Advantages:**
- Controllers are not affected by broker load spikes
- Can use lighter hardware for controllers (low CPU, moderate memory, fast small disk)
- Can scale brokers independently without affecting the quorum
- Cleaner failure domains

---

## KRaft Configuration Deep Dive

### Essential Configuration Properties

#### Common to All KRaft Nodes

```properties
# Unique numeric ID for this node
node.id=1

# Role(s) this node plays
process.roles=broker,controller
# Options: broker, controller, broker,controller

# The controller quorum voters
# Format: {node.id}@{host}:{controller-port}
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Cluster ID (generated once, shared by all nodes)
# Generate with: kafka-storage.sh random-uuid
cluster.id=MkU3OEVBNTcwNTJENDM2Qk
```

#### Controller-Specific Configuration

```properties
process.roles=controller
node.id=1

# Controller listener
listeners=CONTROLLER://0.0.0.0:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT

# Quorum voters
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Metadata log directory
log.dirs=/var/kafka/controller-logs

# Metadata snapshot interval
metadata.log.max.record.bytes.between.snapshots=20971520
```

#### Broker-Specific Configuration

```properties
process.roles=broker
node.id=4

# Broker listeners (for clients)
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://broker1:9092

# Controller connection
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Data log directory
log.dirs=/var/kafka/data-logs
```

#### Combined Mode Configuration

```properties
process.roles=broker,controller
node.id=1

# Both broker and controller listeners
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=PLAINTEXT://node1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT

# Quorum
controller.quorum.voters=1@node1:9093,2@node2:9093,3@node3:9093

# Logs
log.dirs=/var/kafka/logs
```

### Configuration Comparison: ZK vs KRaft

| Setting | ZooKeeper Mode | KRaft Mode |
|---------|---------------|------------|
| Cluster identification | `zookeeper.connect` | `controller.quorum.voters` + `cluster.id` |
| Node identity | `broker.id` | `node.id` |
| Role definition | Implicit (all are brokers) | `process.roles` |
| Controller election | Via ZooKeeper | Via Raft (`controller.quorum.voters`) |
| Storage initialization | Automatic via ZK | Manual via `kafka-storage.sh` |

---

## Controller Failover Process

One of KRaft's biggest advantages is near-instantaneous controller failover.

### Failover Sequence

```mermaid
sequenceDiagram
    participant AC as Active Controller<br/>(Node 1)
    participant SC1 as Standby Controller<br/>(Node 2)
    participant SC2 as Standby Controller<br/>(Node 3)
    participant B as Brokers

    Note over AC,B: Normal Operation (Term 5)
    AC->>SC1: Heartbeat + AppendEntries
    AC->>SC2: Heartbeat + AppendEntries

    Note over AC: Active Controller CRASHES
    AC--xSC1: Heartbeat timeout!
    AC--xSC2: Heartbeat timeout!

    Note over SC1,SC2: Election timeout reached
    SC1->>SC1: Increment term to 6
    SC1->>SC1: Vote for self
    SC1->>SC2: RequestVote (Term 6)
    SC2->>SC1: VoteGranted (Term 6)

    Note over SC1: Node 2 elected leader (Term 6)
    SC1->>SC1: Already has complete metadata log!
    Note over SC1: NO METADATA RELOAD NEEDED

    SC1->>B: New leader notification
    B->>SC1: MetadataFetch (resume from last offset)
    SC1->>B: Metadata records

    Note over SC1,B: Full operation restored in < 1 second
```

### Why KRaft Failover Is Fast

```mermaid
graph TB
    subgraph "ZooKeeper Failover (Slow)"
        ZS1[1. Detect controller failure<br/>via ZK session timeout<br/>~6-30 seconds]
        ZS2[2. New controller elected<br/>via ZK ephemeral node<br/>~1-5 seconds]
        ZS3[3. Read ALL metadata<br/>from ZooKeeper<br/>~10-120 seconds for large clusters]
        ZS4[4. Load metadata into memory<br/>~5-30 seconds]
        ZS5[5. Resume operations]

        ZS1 --> ZS2 --> ZS3 --> ZS4 --> ZS5
    end

    subgraph "KRaft Failover (Fast)"
        KS1[1. Detect controller failure<br/>via missed heartbeats<br/>~hundreds of milliseconds]
        KS2[2. New controller elected<br/>via Raft vote<br/>~milliseconds]
        KS3[3. Metadata already in memory<br/>NO RELOAD NEEDED<br/>~0 seconds]
        KS4[4. Resume operations]

        KS1 --> KS2 --> KS3 --> KS4
    end

    style ZS1 fill:#f44336,color:#fff
    style ZS3 fill:#f44336,color:#fff
    style KS1 fill:#4CAF50,color:#fff
    style KS3 fill:#4CAF50,color:#fff
```

---

## Quorum Controller Internals

### How the Quorum Controller Processes Requests

The quorum controller is single-threaded for metadata writes, which simplifies correctness:

```mermaid
graph TB
    subgraph "Quorum Controller"
        Q[Request Queue]
        EL[Event Loop<br/>Single Threaded]
        SL[State Machine<br/>In-Memory Metadata]
        RL[Raft Log<br/>__cluster_metadata]

        Q --> EL
        EL -->|"apply"| SL
        EL -->|"append"| RL
    end

    subgraph "Incoming Requests"
        R1[CreateTopic]
        R2[AlterPartition]
        R3[BrokerHeartbeat]
        R4[ElectLeader]
    end

    R1 --> Q
    R2 --> Q
    R3 --> Q
    R4 --> Q

    RL -->|"replicate via Raft"| F1[Follower 1]
    RL -->|"replicate via Raft"| F2[Follower 2]

    style EL fill:#FF9800,color:#fff
    style SL fill:#4CAF50,color:#fff
    style RL fill:#2196F3,color:#fff
```

### Broker Heartbeats and Fencing

In KRaft, brokers send regular heartbeats to the active controller. If a broker misses heartbeats, the controller **fences** it (marks it as unavailable).

```mermaid
sequenceDiagram
    participant B as Broker
    participant AC as Active Controller

    loop Every broker.heartbeat.interval.ms
        B->>AC: BrokerHeartbeat(broker=4, epoch=1)
        AC->>B: BrokerHeartbeatResponse(shouldFence=false)
    end

    Note over B: Broker becomes unresponsive
    B--xAC: Missed heartbeats

    Note over AC: broker.session.timeout.ms expires
    AC->>AC: FenceBrokerRecord(broker=4)
    AC->>AC: Reassign partition leaders<br/>away from broker 4

    Note over B: Broker recovers
    B->>AC: BrokerRegistration(broker=4)
    AC->>AC: UnfenceBrokerRecord(broker=4)
    AC->>B: You are unfenced, resume operations
```

### Key Timing Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `broker.heartbeat.interval.ms` | 2000 | How often brokers send heartbeats |
| `broker.session.timeout.ms` | 9000 | Time before a broker is fenced |
| `controller.quorum.election.timeout.ms` | 1000 | Max time for a Raft election |
| `controller.quorum.fetch.timeout.ms` | 2000 | Timeout for follower fetches |
| `controller.quorum.election.backoff.max.ms` | 1000 | Max backoff between election attempts |

---

## KRaft Metadata Log Structure

### Log Segments and Snapshots

The `__cluster_metadata` log is stored on disk in the same format as regular Kafka logs, with segments and indexes:

```
/var/kafka/controller-logs/__cluster_metadata-0/
  00000000000000000000.log        # First log segment
  00000000000000000000.index      # Offset index
  00000000000000000000.timeindex  # Time index
  00000000000000001000.log        # Second log segment
  00000000000000001000.index
  00000000000000001000.timeindex
  00000000000000000500-0.checkpoint.json  # Snapshot at offset 500
```

### Snapshot Contents

A metadata snapshot is a compact representation of the **entire cluster state** at a specific offset. It contains:

- All registered brokers and their state
- All topics and their configurations
- All partition assignments, leaders, and ISR lists
- All ACL entries
- All client quotas
- All SCRAM credentials
- Feature flags

After a snapshot is created, log segments before the snapshot offset can be deleted, keeping disk usage bounded.

---

## Migration from ZooKeeper to KRaft

### Migration Overview

Kafka provides a migration path from ZooKeeper mode to KRaft mode using a **bridge** mechanism.

```mermaid
graph TB
    subgraph "Phase 1: Deploy Controllers"
        ZK[ZooKeeper<br/>Ensemble]
        B1[Broker 1<br/>ZK mode]
        B2[Broker 2<br/>ZK mode]
        C1[Controller 1<br/>NEW]
        C2[Controller 2<br/>NEW]
        C3[Controller 3<br/>NEW]

        B1 <--> ZK
        B2 <--> ZK
        C1 <-->|Raft| C2
        C2 <-->|Raft| C3
    end

    subgraph "Phase 2: Bridge Mode"
        ZK2[ZooKeeper]
        B3[Broker 1<br/>Migration mode]
        B4[Broker 2<br/>Migration mode]
        C4[Controller 1<br/>Active - reads from ZK<br/>writes to Raft]
        C5[Controller 2]
        C6[Controller 3]

        B3 <--> ZK2
        B4 <--> ZK2
        C4 <-->|Raft| C5
        C5 <-->|Raft| C6
        C4 <-->|"ZK migration bridge"| ZK2
    end

    subgraph "Phase 3: KRaft Mode"
        B5[Broker 1<br/>KRaft mode]
        B6[Broker 2<br/>KRaft mode]
        C7[Controller 1<br/>Active]
        C8[Controller 2]
        C9[Controller 3]

        B5 -->|metadata| C7
        B6 -->|metadata| C7
        C7 <-->|Raft| C8
        C8 <-->|Raft| C9
    end

    style ZK fill:#f44336,color:#fff
    style ZK2 fill:#FF9800,color:#fff
    style C1 fill:#4CAF50,color:#fff
    style C4 fill:#FF9800,color:#fff
    style C7 fill:#4CAF50,color:#fff
```

### Migration Steps

#### Step 1: Deploy KRaft Controller Quorum

```bash
# Generate a cluster ID (must match existing cluster)
kafka-storage.sh random-uuid
# Or use existing cluster ID from ZooKeeper

# Format controller storage
kafka-storage.sh format \
  --config controller.properties \
  --cluster-id <cluster-id>

# Start controller nodes
kafka-server-start.sh controller.properties
```

#### Step 2: Enable Migration on Controllers

```properties
# controller.properties - add migration config
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181
zookeeper.metadata.migration.enable=true
```

#### Step 3: Reconfigure Brokers for Migration

```properties
# broker server.properties - add controller config
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=...,CONTROLLER:PLAINTEXT

# Keep ZooKeeper connection during migration
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181
zookeeper.metadata.migration.enable=true
```

#### Step 4: Rolling Restart Brokers

Restart brokers one at a time with the new configuration.

#### Step 5: Verify Migration

```bash
# Check migration status
kafka-metadata.sh --snapshot /var/kafka/controller-logs/__cluster_metadata-0/00000000000000000000.log \
  --cluster-id <cluster-id>
```

#### Step 6: Complete Migration (Remove ZooKeeper)

Once all brokers are running in migration mode and metadata is fully synced:

1. Remove `zookeeper.connect` from broker configs
2. Remove `zookeeper.metadata.migration.enable` from all configs
3. Rolling restart all brokers
4. Rolling restart controllers
5. Decommission ZooKeeper ensemble

---

## Current Status and Roadmap

### KRaft Maturity Timeline

| Version | Milestone |
|---------|-----------|
| Kafka 2.8 (2021) | KRaft early access (development only) |
| Kafka 3.0 (2021) | KRaft preview (not production ready) |
| Kafka 3.3 (2022) | KRaft production ready for new clusters |
| Kafka 3.4 (2023) | ZK-to-KRaft migration support (early access) |
| Kafka 3.5 (2023) | ZK-to-KRaft migration (production ready) |
| Kafka 3.6 (2023) | Migration improvements |
| Kafka 3.7 (2024) | ZooKeeper deprecated |
| Kafka 4.0 (2024) | ZooKeeper support removed |

### Key Points

- **New clusters** should always use KRaft mode (since Kafka 3.3)
- **Existing clusters** should plan migration to KRaft
- **ZooKeeper is deprecated** as of Kafka 3.7 and removed in Kafka 4.0
- KRaft supports all Kafka features including transactions, ACLs, quotas, and SCRAM credentials

### Features Fully Supported in KRaft

- Topic management (create, delete, alter)
- Partition reassignment
- ACLs and authorization
- SCRAM authentication
- Client quotas
- Transactions
- Idempotent producers
- Consumer groups
- Kafka Connect
- Kafka Streams
- Tiered storage

---

## Summary

KRaft represents one of the most significant architectural changes in Kafka's history. Key takeaways:

1. **KRaft eliminates ZooKeeper**, reducing operational complexity by removing an entire distributed system from the architecture
2. **Metadata is stored as a Kafka log** (`__cluster_metadata`), using the Raft consensus protocol for replication
3. **Controller failover is near-instantaneous** because standby controllers already have the complete metadata
4. **Scalability improves dramatically** -- clusters can support millions of partitions
5. **Combined mode** is suitable for small clusters; **isolated mode** is recommended for large production deployments
6. **Migration from ZooKeeper** is supported via a bridge mechanism that allows gradual, zero-downtime transition
7. **ZooKeeper is deprecated** in Kafka 3.7 and removed in Kafka 4.0 -- all clusters should migrate
