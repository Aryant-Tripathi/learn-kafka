# Module 04 - Kafka Internal Architecture

> **Module Type:** Theory-only (no Spring Boot code)
>
> This is the most critical module in the course. Understanding Kafka's internals separates someone who _uses_ Kafka from someone who can _operate, debug, and design systems around_ Kafka. Every concept here has direct implications for production reliability, performance tuning, and failure recovery.

---

## Table of Contents

1. [Broker Architecture](#1-broker-architecture)
2. [Storage Architecture](#2-storage-architecture)
3. [Replication Protocol](#3-replication-protocol)
4. [Controller](#4-controller)
5. [ZooKeeper's Role (Legacy)](#5-zookeepers-role-legacy)
6. [KRaft Overview](#6-kraft-overview)
7. [Producer-Broker Interaction](#7-producer-broker-interaction)
8. [Consumer-Broker Interaction](#8-consumer-broker-interaction)
9. [Why Kafka is Fast](#9-why-kafka-is-fast)

---

## 1. Broker Architecture

A Kafka **broker** is a single Kafka server process. A Kafka **cluster** is a group of brokers working together. Each broker is identified by a unique integer `broker.id`.

### 1.1 Broker Startup and Registration

When a Kafka broker starts up, it goes through a well-defined lifecycle:

1. **Load configuration** -- reads `server.properties` (or environment-based config in containerized setups).
2. **Initialize log directories** -- scans `log.dirs` for existing partition data; recovers from unclean shutdowns via `.kafka_cleanshutdown` marker files.
3. **Register with the cluster metadata system**:
   - In **ZooKeeper mode**: creates an ephemeral znode at `/brokers/ids/<broker.id>` containing host, port, endpoints, rack info, and supported features. The ephemeral nature means ZK automatically deregisters the broker if the session dies.
   - In **KRaft mode**: sends a `BrokerRegistration` request to the active controller.
4. **Load topic partition data** -- reads partition metadata, determines which partitions this broker is a leader or follower for, and begins replication.
5. **Start accepting client connections** -- the broker's socket server begins listening on configured listeners.

```
Broker startup sequence (simplified):

  server.properties
        |
        v
  +-----------------+
  | Load Config     |
  +-----------------+
        |
        v
  +-----------------+
  | Initialize Log  |
  | Directories     |
  +-----------------+
        |
        v
  +-----------------+         +------------------+
  | Register with   |-------->| ZK / KRaft       |
  | Cluster         |         | Controller       |
  +-----------------+         +------------------+
        |
        v
  +-----------------+
  | Load Partition  |
  | Metadata        |
  +-----------------+
        |
        v
  +-----------------+
  | Start Socket    |
  | Server          |
  +-----------------+
        |
        v
  [Broker Ready]
```

### 1.2 Request Handling Pipeline

This is one of the most important internal concepts. Kafka uses a **Reactor pattern** for network I/O, which is the key to its ability to handle thousands of concurrent connections efficiently.

```mermaid
flowchart LR
    subgraph Clients
        P1[Producer 1]
        P2[Producer 2]
        C1[Consumer 1]
        C2[Consumer 2]
    end

    subgraph SocketServer["Socket Server"]
        ACC["Acceptor Thread<br/>(1 per listener)"]
        NP1["Network Thread 1<br/>(Processor)"]
        NP2["Network Thread 2<br/>(Processor)"]
        NP3["Network Thread 3<br/>(Processor)"]
    end

    subgraph Queues
        RQ["Request Queue<br/>(shared, bounded)"]
        RP1["Response Queue 1<br/>(per processor)"]
        RP2["Response Queue 2<br/>(per processor)"]
        RP3["Response Queue 3<br/>(per processor)"]
    end

    subgraph KafkaRequestHandlerPool["I/O Thread Pool"]
        IO1["I/O Thread 1"]
        IO2["I/O Thread 2"]
        IO3["I/O Thread 3"]
        IO4["I/O Thread 4"]
        IO5["I/O Thread 5"]
        IO6["I/O Thread 6"]
        IO7["I/O Thread 7"]
        IO8["I/O Thread 8"]
    end

    P1 & P2 & C1 & C2 -->|TCP| ACC
    ACC -->|"Round-robin<br/>assign"| NP1 & NP2 & NP3
    NP1 & NP2 & NP3 -->|"Read complete<br/>request"| RQ
    RQ --> IO1 & IO2 & IO3 & IO4 & IO5 & IO6 & IO7 & IO8
    IO1 & IO2 --> RP1
    IO3 & IO4 --> RP2
    IO5 & IO6 --> RP3
    IO7 & IO8 --> RP1
    RP1 --> NP1
    RP2 --> NP2
    RP3 --> NP3
    NP1 & NP2 & NP3 -->|"Send response<br/>back to client"| P1 & P2 & C1 & C2
```

**The flow in detail:**

| Step | Component | What Happens |
|------|-----------|-------------|
| 1 | **Acceptor Thread** | Listens on the broker's port (e.g., 9092). Accepts new TCP connections. Assigns each connection to a Processor (Network Thread) using round-robin. There is **one Acceptor per listener** (e.g., one for PLAINTEXT:9092, one for SSL:9093). |
| 2 | **Processor (Network Thread)** | Each processor uses Java NIO Selectors to handle reads/writes on many connections concurrently. It reads a complete request from the socket, wraps it in a `RequestChannel.Request` object, and places it on the **Request Queue**. |
| 3 | **Request Queue** | A shared, bounded `ArrayBlockingQueue`. All processors enqueue here; all I/O threads dequeue from here. The queue size is controlled by `queued.max.requests` (default: 500). |
| 4 | **I/O Thread (KafkaRequestHandler)** | Picks up a request, processes it (disk read/write, metadata lookup, etc.), and puts the response on the **Response Queue** of the originating Processor. |
| 5 | **Response Queue** | Each Processor has its own response queue. The Processor picks up responses and writes them back to the client socket. |

### 1.3 Network Thread Model Configuration

| Property | Default | Description |
|----------|---------|-------------|
| `num.network.threads` | 3 | Number of Processor threads per listener. These handle socket reads/writes. Increase if you see high network wait times. |
| `num.io.threads` | 8 | Number of I/O handler threads. These do the actual request processing (disk I/O, replication coordination). Increase if you see high request queue time. |
| `queued.max.requests` | 500 | Max requests that can be queued before the network threads start blocking. Acts as backpressure. |
| `socket.send.buffer.bytes` | 102400 | SO_SNDBUF for broker sockets. |
| `socket.receive.buffer.bytes` | 102400 | SO_RCVBUF for broker sockets. |

**Rule of thumb:**
- `num.network.threads` should roughly equal the number of CPU cores dedicated to networking (usually 3-8).
- `num.io.threads` should be higher, roughly equal to the number of disks or 2x CPU cores (usually 8-16).

### 1.4 Purgatory (Delayed Operations)

Purgatory is Kafka's internal mechanism for handling requests that **cannot be completed immediately** but should not block I/O threads.

**When does this happen?**

| Request Type | Why It Gets Delayed |
|-------------|-------------------|
| **Produce with `acks=all`** | The leader has written the message, but must wait for all ISR followers to replicate it before responding. |
| **Fetch with `fetch.min.bytes`** | A consumer asked for data, but the partition does not have enough new data yet. Instead of returning empty, the broker waits. |
| **Join Group** | The group coordinator waits for all consumers to send JoinGroup before assigning partitions. |
| **Delete Records** | Must wait for log segment deletion to complete. |

**How Purgatory works:**

1. The I/O thread determines that a request cannot be completed immediately.
2. It creates a `DelayedOperation` and puts it in the Purgatory (a time-based priority queue / hierarchical timing wheel).
3. The I/O thread is **freed** to process other requests (this is critical for throughput).
4. The operation can be completed in two ways:
   - **Satisfied**: some external event (e.g., follower replication catches up) triggers completion.
   - **Expired**: the timeout fires (e.g., `request.timeout.ms`), and the broker returns an error or partial result.

```mermaid
flowchart TD
    REQ["Incoming Request<br/>(e.g., Produce acks=all)"]
    IO["I/O Thread processes request"]
    CAN{"Can complete<br/>immediately?"}
    RESP["Send Response"]
    PURG["Purgatory<br/>(Timing Wheel)"]
    WAIT{"Condition<br/>satisfied?"}
    TIMEOUT["Timeout Expired"]
    ERR["Return Error/Partial"]

    REQ --> IO --> CAN
    CAN -->|Yes| RESP
    CAN -->|No| PURG
    PURG --> WAIT
    WAIT -->|"Yes (e.g., ISR<br/>caught up)"| RESP
    WAIT -->|"No, timer fires"| TIMEOUT --> ERR
```

Kafka replaced the original `DelayedOperationPurgatory` (based on `java.util.concurrent.DelayQueue`) with a **Hierarchical Timing Wheel** in [KIP-5](https://cwiki.apache.org/confluence/display/KAFKA/KIP-5+-+Purgatory+Redesign) for O(1) insertion and deletion of delayed operations.

---

## 2. Storage Architecture

Kafka's storage design is what makes it fundamentally different from traditional message brokers. Messages are **persisted to disk** as the primary path, and Kafka relies on the OS page cache to make this fast.

### 2.1 Log Segments: How Topics Are Stored on Disk

A topic is divided into **partitions**. Each partition is stored as a directory on one of the broker's `log.dirs` paths.

```
/var/kafka-data/
  |
  +-- orders-0/                    <-- topic "orders", partition 0
  |     +-- 00000000000000000000.log
  |     +-- 00000000000000000000.index
  |     +-- 00000000000000000000.timeindex
  |     +-- 00000000000004932100.log
  |     +-- 00000000000004932100.index
  |     +-- 00000000000004932100.timeindex
  |     +-- 00000000000009821450.log      <-- active segment
  |     +-- 00000000000009821450.index
  |     +-- 00000000000009821450.timeindex
  |     +-- leader-epoch-checkpoint
  |     +-- partition.metadata
  |
  +-- orders-1/                    <-- topic "orders", partition 1
  |     +-- ...
  |
  +-- payments-0/                  <-- topic "payments", partition 0
        +-- ...
```

Key observations:
- The directory name format is `<topic>-<partition>`.
- Each partition is split into **segments**. Only the **last segment** (the "active segment") is open for writes.
- The file name is the **base offset** of the first message in that segment (zero-padded to 20 digits).

### 2.2 Segment Files In Detail

Each segment consists of three files:

```mermaid
flowchart LR
    subgraph Segment["Segment (base offset: 4932100)"]
        LOG["00000000000004932100.log<br/>---------------------------<br/>Actual message data<br/>(record batches)<br/>Sequential append-only"]
        IDX["00000000000004932100.index<br/>---------------------------<br/>Offset -> Physical Position<br/>mapping (sparse index)<br/>Maps relative offset to<br/>byte position in .log"]
        TDX["00000000000004932100.timeindex<br/>---------------------------<br/>Timestamp -> Offset<br/>mapping (sparse index)<br/>Maps timestamp to<br/>relative offset"]
    end

    LOG --- IDX --- TDX
```

#### The `.log` file (Data File)

Contains the actual record batches. Each record batch has:

| Field | Description |
|-------|-------------|
| Base Offset | The offset of the first record in the batch |
| Batch Length | Size in bytes |
| Partition Leader Epoch | The leader epoch when batch was produced |
| Magic | Format version (currently 2) |
| CRC | Checksum of the batch |
| Attributes | Compression, timestamp type, transactional, etc. |
| Last Offset Delta | Difference between last and first offset in batch |
| First Timestamp | Timestamp of first record |
| Max Timestamp | Max timestamp in batch |
| Producer ID | For idempotent/transactional producers |
| Producer Epoch | For idempotent/transactional producers |
| Base Sequence | For idempotent producers |
| Records | The actual messages |

#### The `.index` file (Offset Index)

This is a **sparse** index. Not every offset is indexed -- only every `log.index.interval.bytes` (default: 4096 bytes) of data written to the `.log` file gets an entry.

Each entry is 8 bytes:
- **Relative offset** (4 bytes): offset relative to the segment's base offset.
- **Physical position** (4 bytes): byte position in the `.log` file.

```
.index file contents (conceptual):
+------------------+-------------------+
| Relative Offset  | Physical Position |
+------------------+-------------------+
|        0         |         0         |
|       42         |      4096         |
|       87         |      8192         |
|      134         |     12288         |
|      ...         |       ...         |
+------------------+-------------------+
```

#### The `.timeindex` file (Time Index)

Also sparse. Each entry is 12 bytes:
- **Timestamp** (8 bytes): the max timestamp seen up to this point.
- **Relative offset** (4 bytes): the offset corresponding to that timestamp.

Used for time-based lookups (e.g., `offsetsForTimes()` API).

### 2.3 How Kafka Finds a Message by Offset

This is a frequently asked interview question and a critical concept.

**Problem:** A consumer asks for messages starting at offset 7,654,321. How does the broker find that message?

```mermaid
flowchart TD
    REQ["Consumer requests offset 7,654,321"]
    S1["Step 1: Find the right SEGMENT<br/>Binary search on segment file names<br/>(base offsets)"]
    S2["Step 2: Find position in .INDEX<br/>Binary search for largest entry<br/><= relative offset (7654321 - base)"]
    S3["Step 3: Scan the .LOG file<br/>Start from physical position found<br/>in Step 2, scan forward until<br/>we reach offset 7,654,321"]
    S4["Step 4: Return records<br/>starting from this position"]

    REQ --> S1 --> S2 --> S3 --> S4

    style S1 fill:#e1f5fe
    style S2 fill:#e8f5e9
    style S3 fill:#fff3e0
    style S4 fill:#f3e5f5
```

**Detailed walkthrough:**

1. **Binary search on segment names:** The broker has segments with base offsets like `[0, 4932100, 9821450]`. Binary search finds the largest base offset that is `<= 7654321`. Answer: segment `4932100`.

2. **Binary search on `.index`:** Open `00000000000004932100.index`. The relative offset we're looking for is `7654321 - 4932100 = 2722221`. Binary search finds the largest indexed relative offset `<= 2722221`. Suppose it finds relative offset `2722190` at physical position `1,342,976`.

3. **Linear scan in `.log`:** Open `00000000000004932100.log`, seek to byte position `1,342,976`, and scan forward through record batches until we find offset `7654321`. Because the index is sparse (entries every ~4KB), this scan is bounded and short.

4. **Return data:** Read from this position up to `fetch.max.bytes` and return to the consumer.

**Why is this efficient?**
- Two binary searches (very fast, O(log n)).
- One short linear scan (bounded by `log.index.interval.bytes`).
- The `.index` and `.timeindex` files are **memory-mapped (mmap)**, so they sit in memory.
- The `.log` file reads benefit from the OS **page cache**.

### 2.4 Log Compaction

Log compaction is an alternative to time/size-based retention. Instead of deleting old segments, Kafka keeps **the latest value for each key** and discards older values.

```mermaid
flowchart TD
    subgraph Before["Before Compaction"]
        direction LR
        B1["offset 0<br/>key=A, val=1"]
        B2["offset 1<br/>key=B, val=2"]
        B3["offset 2<br/>key=A, val=3"]
        B4["offset 3<br/>key=C, val=4"]
        B5["offset 4<br/>key=B, val=5"]
        B6["offset 5<br/>key=A, val=6"]
        B7["offset 6<br/>key=D, val=7"]
        B1 --- B2 --- B3 --- B4 --- B5 --- B6 --- B7
    end

    COMPACT["Log Compaction<br/>(background thread)"]

    subgraph After["After Compaction"]
        direction LR
        A1["offset 3<br/>key=C, val=4"]
        A2["offset 4<br/>key=B, val=5"]
        A3["offset 5<br/>key=A, val=6"]
        A4["offset 6<br/>key=D, val=7"]
        A1 --- A2 --- A3 --- A4
    end

    Before --> COMPACT --> After
```

**How compaction works internally:**

1. The **Log Cleaner** runs as background threads (configurable via `log.cleaner.threads`, default 1).
2. It selects the "dirtiest" log (highest ratio of dirty/total messages).
3. It builds an **offset map** in memory: a hash map of `key -> (latest offset, position)` by scanning the "dirty" section (head) of the log.
4. It re-copies the "clean" section (tail), skipping any messages whose key has a newer offset in the offset map.
5. The result is a compacted log where each key appears only once (with its latest value).

**Configuration:**

| Property | Default | Description |
|----------|---------|-------------|
| `cleanup.policy` | `delete` | Set to `compact` for compaction, or `compact,delete` for both. |
| `min.compaction.lag.ms` | 0 | Minimum time a message must remain uncompacted. |
| `max.compaction.lag.ms` | Long.MAX | Maximum time before compaction is forced. |
| `min.cleanable.dirty.ratio` | 0.5 | Ratio of dirty/total log that triggers cleaning. |
| `log.cleaner.threads` | 1 | Number of cleaner threads. |

**Use cases for log compaction:**
- **Changelog topics** for Kafka Streams state stores.
- **Database CDC** (Change Data Capture) -- the topic acts as a materialized view of the database.
- **Configuration distribution** -- latest config for each service.
- **`__consumer_offsets`** -- stores latest committed offset per consumer group/partition.

**Tombstones:** To delete a key, produce a message with that key and a `null` value. The compactor will eventually remove all records for that key (after `delete.retention.ms`, default 24 hours).

### 2.5 Log Retention

When `cleanup.policy=delete` (the default), Kafka deletes old data based on:

| Strategy | Property | Default | How It Works |
|----------|----------|---------|-------------|
| **Time-based** | `retention.ms` | 604800000 (7 days) | Deletes segments whose **max timestamp** is older than the retention period. |
| **Size-based** | `retention.bytes` | -1 (unlimited) | When total partition size exceeds this, deletes oldest segments first. |
| **Start offset** | `log.retention.check.interval.ms` | 300000 (5 min) | How often the retention thread checks. |

Important: retention operates on **whole segments**, not individual messages. A segment is only eligible for deletion when **all** its messages are past the retention period. This means actual data retention can be up to `retention.ms + segment.ms` (or `segment.bytes`) in the worst case.

### 2.6 Zero-Copy Transfer (sendfile System Call)

This is one of Kafka's most famous performance optimizations.

**Traditional data transfer (without zero-copy):**

```mermaid
flowchart LR
    subgraph Traditional["Traditional Transfer (4 copies, 4 context switches)"]
        direction TB
        DISK["Disk"]
        KC1["Kernel Buffer<br/>(Read Buffer)"]
        UB["User-Space Buffer<br/>(Application)"]
        KC2["Kernel Buffer<br/>(Socket Buffer)"]
        NIC["NIC Buffer<br/>(Network Card)"]

        DISK -->|"1. DMA copy<br/>(disk -> kernel)"| KC1
        KC1 -->|"2. CPU copy<br/>(kernel -> user)"| UB
        UB -->|"3. CPU copy<br/>(user -> kernel)"| KC2
        KC2 -->|"4. DMA copy<br/>(kernel -> NIC)"| NIC
    end
```

**Zero-copy transfer (with sendfile):**

```mermaid
flowchart LR
    subgraph ZeroCopy["Zero-Copy Transfer (2 copies, 2 context switches)"]
        direction TB
        DISK2["Disk"]
        KC3["Kernel Buffer<br/>(Read Buffer / Page Cache)"]
        NIC2["NIC Buffer<br/>(Network Card)"]

        DISK2 -->|"1. DMA copy<br/>(disk -> kernel)"| KC3
        KC3 -->|"2. DMA copy<br/>(kernel -> NIC)<br/>via sendfile() syscall"| NIC2
    end
```

**What changes:**
- Data **never enters user space**. The kernel transfers directly from the page cache to the network socket.
- This eliminates **2 CPU copies** and **2 context switches**.
- Kafka uses Java's `FileChannel.transferTo()`, which maps to the OS-level `sendfile()` system call on Linux.

**When does Kafka use zero-copy?**
- For **consumer fetch requests** when data is being read from disk (or more precisely, from page cache) and sent to consumers.
- It does **not** apply to SSL/TLS connections (because encryption requires data in user space) or compressed data that needs re-compression.

### 2.7 Page Cache Usage

Kafka deliberately delegates caching to the OS rather than managing its own cache in the JVM heap.

**Why this is brilliant:**

1. **No GC pressure:** If Kafka cached data in the JVM heap, the GC pauses would be devastating at high throughput. By using the OS page cache, Kafka's JVM heap stays small and GC pauses are minimal.

2. **Survives process restarts:** If the Kafka process crashes and restarts, the page cache is still warm. A JVM heap cache would be empty.

3. **Automatic memory management:** The OS is extremely good at managing page cache -- it uses all available free RAM and evicts pages using LRU. No tuning needed.

4. **Double-buffering avoided:** If Kafka maintained its own cache, data would exist both in the JVM heap AND in the page cache (the OS caches all file reads). This would waste 2x the memory.

**Practical implication:** This is why Kafka brokers should be given plenty of RAM but a relatively small JVM heap (6-12 GB is common even for heavy-throughput brokers). The rest of the RAM is used by the OS for page cache.

```
Total Broker RAM: 64 GB
  |
  +-- JVM Heap: 6-12 GB (for broker metadata, request processing)
  |
  +-- OS Page Cache: 50-56 GB (for caching log segment data)
  |
  +-- OS + other: ~2 GB
```

### 2.8 Sequential I/O vs Random I/O

Traditional databases and message brokers use B-trees or hash indexes that cause **random I/O** patterns (seeking to arbitrary disk locations). Kafka uses an **append-only log** that produces purely **sequential I/O**.

| Metric | Sequential I/O | Random I/O |
|--------|---------------|------------|
| HDD throughput | 100-200 MB/s | 0.1-1 MB/s |
| SSD throughput | 500-3000 MB/s | 50-200 MB/s |
| Latency | Predictable | Unpredictable |

Sequential writes on a modern HDD can actually be **faster** than random reads on an SSD. This is why Kafka can achieve such high throughput even on spinning disks.

Kafka's disk access patterns:
- **Writes:** Always sequential append to the active segment.
- **Reads (consumers caught up):** Served from page cache, no disk I/O at all.
- **Reads (consumers behind):** Sequential reads from disk, which the OS can prefetch efficiently.

---

## 3. Replication Protocol

Replication is what makes Kafka fault-tolerant. Every partition can have multiple **replicas** spread across different brokers.

### 3.1 Leader and Follower Replicas

- Every partition has exactly **one leader replica** and zero or more **follower replicas**.
- **All** produce and consume requests go to the **leader**. Followers exist only for redundancy (with the exception of follower fetching, added in KIP-392).
- The total number of replicas is the **replication factor** (typically 3 in production).

```mermaid
flowchart TD
    subgraph Cluster
        subgraph Broker1["Broker 1"]
            L["orders-0<br/>LEADER"]
        end
        subgraph Broker2["Broker 2"]
            F1["orders-0<br/>FOLLOWER (ISR)"]
        end
        subgraph Broker3["Broker 3"]
            F2["orders-0<br/>FOLLOWER (ISR)"]
        end
    end

    PROD["Producer"] -->|"Produce"| L
    CONS["Consumer"] -->|"Fetch"| L
    L -->|"Replicate<br/>(Fetch)"| F1
    L -->|"Replicate<br/>(Fetch)"| F2

    style L fill:#4caf50,color:#fff
    style F1 fill:#2196f3,color:#fff
    style F2 fill:#2196f3,color:#fff
```

**Important:** Followers replicate by sending **Fetch requests** to the leader, identical to how consumers fetch data. The leader does not push data to followers.

### 3.2 ISR (In-Sync Replicas)

The ISR is the set of replicas that are "caught up" with the leader. It always includes the leader itself.

**A follower is in the ISR if:**
- It has sent a fetch request to the leader within `replica.lag.time.max.ms` (default: 30000 ms = 30 seconds).

**A follower is removed from the ISR if:**
- It has not sent a fetch request for longer than `replica.lag.time.max.ms`. This could happen because of a slow disk, network partition, GC pause, or broker crash.

**Why ISR matters:**
- When `acks=all`, the leader waits for **all ISR members** to acknowledge before responding to the producer.
- Only ISR members are eligible to become the new leader if the current leader fails (unless `unclean.leader.election.enable=true`).

```mermaid
sequenceDiagram
    participant Producer
    participant Leader as Leader (Broker 1)
    participant F1 as Follower 1 (Broker 2)
    participant F2 as Follower 2 (Broker 3)

    Note over Leader,F2: ISR = {Broker1, Broker2, Broker3}

    Producer->>Leader: Produce (acks=all)
    Leader->>Leader: Write to local log
    F1->>Leader: Fetch request
    Leader->>F1: Return new data
    F1->>F1: Write to local log
    F2->>Leader: Fetch request
    Leader->>F2: Return new data
    F2->>F2: Write to local log
    Note over Leader: All ISR members caught up
    Leader->>Producer: Ack (success)

    Note over F2: Broker 3 becomes slow...
    Note over Leader,F2: After replica.lag.time.max.ms
    Note over Leader,F2: ISR shrinks to {Broker1, Broker2}
```

### 3.3 High Watermark and Log End Offset

These are two crucial offsets maintained per partition replica:

```mermaid
flowchart LR
    subgraph Leader["Leader Replica"]
        direction LR
        LM0["offset 0"]
        LM1["offset 1"]
        LM2["offset 2"]
        LM3["offset 3"]
        LM4["offset 4"]
        LM5["offset 5"]
        LM6["offset 6"]
        LM7["offset 7"]

        LM0 --- LM1 --- LM2 --- LM3 --- LM4 --- LM5 --- LM6 --- LM7

        HW["High Watermark = 5"]
        LEO["Log End Offset = 8"]
    end

    subgraph Follower1["Follower 1"]
        direction LR
        F1M0["offset 0"]
        F1M1["offset 1"]
        F1M2["offset 2"]
        F1M3["offset 3"]
        F1M4["offset 4"]
        F1M5["offset 5"]
        F1M6["offset 6"]

        F1M0 --- F1M1 --- F1M2 --- F1M3 --- F1M4 --- F1M5 --- F1M6
        F1LEO["LEO = 7"]
    end

    subgraph Follower2["Follower 2"]
        direction LR
        F2M0["offset 0"]
        F2M1["offset 1"]
        F2M2["offset 2"]
        F2M3["offset 3"]
        F2M4["offset 4"]

        F2M0 --- F2M1 --- F2M2 --- F2M3 --- F2M4
        F2LEO["LEO = 5"]
    end

    style HW fill:#ff9800,color:#fff
    style LEO fill:#f44336,color:#fff
    style F1LEO fill:#f44336,color:#fff
    style F2LEO fill:#f44336,color:#fff
```

| Concept | Definition |
|---------|-----------|
| **Log End Offset (LEO)** | The offset of the next message to be written. Each replica has its own LEO. |
| **High Watermark (HW)** | The offset up to which all ISR replicas have replicated. `HW = min(LEO of all ISR members)`. **Consumers can only read up to the HW.** |

**Why consumers can only read up to HW:**
- Messages above the HW are not yet fully replicated. If the leader crashes before replication completes, those messages would be lost. Exposing them to consumers would violate the "committed = durable" guarantee.

**How HW advances:**
1. Producer sends message. Leader writes it, advancing its LEO.
2. Followers fetch and write, advancing their LEOs.
3. When followers send their next fetch request, they include their current LEO (the "fetch offset").
4. The leader uses this to compute the new HW: `min(all ISR LEOs)`.
5. The leader piggybacks the new HW on the fetch response.
6. Followers update their local HW copy.

### 3.4 How Followers Replicate (Fetch Requests)

Followers are essentially special consumers that fetch from the leader:

1. Each follower runs a **ReplicaFetcherThread** per source broker.
2. The fetcher sends `Fetch` requests to the leader, specifying the offset it wants to fetch from.
3. The leader responds with the requested data plus the current HW.
4. The follower writes the data to its local log and updates its LEO and HW.
5. The cycle repeats continuously.

**Key configuration:**

| Property | Default | Description |
|----------|---------|-------------|
| `replica.fetch.min.bytes` | 1 | Minimum bytes the leader should have before responding. |
| `replica.fetch.wait.max.ms` | 500 | Max time the leader waits for `replica.fetch.min.bytes`. |
| `replica.fetch.max.bytes` | 1048576 (1 MB) | Max bytes per fetch response. |

### 3.5 Leader Epoch and Fencing

The **leader epoch** is a monotonically increasing integer that is incremented every time a new leader is elected for a partition. It solves the problem of **log divergence** during leader changes.

**The problem without leader epochs:**

1. Leader (Broker A) has messages at offsets 0-10. HW = 8.
2. Follower (Broker B) has replicated up to offset 8 (HW).
3. Broker A crashes. Broker B becomes the new leader.
4. Broker B receives new messages at offsets 9, 10 (different from what A had at 9, 10).
5. Broker A comes back. Its log has offsets 9, 10 that are different from the new leader's.

**Solution with leader epochs:**

When Broker A comes back, it sends a `LeaderEpochRequest` to the new leader (Broker B). Broker B responds with the end offset for the old epoch. Broker A truncates its log to that offset, discarding divergent messages, and then starts fetching from the new leader.

Each partition maintains a `leader-epoch-checkpoint` file:

```
LeaderEpoch  StartOffset
0            0
1            8
2            156
```

This was introduced in [KIP-101](https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation).

### 3.6 Unclean Leader Election

| Setting | Behavior |
|---------|----------|
| `unclean.leader.election.enable=false` (default since 0.11.0) | If all ISR replicas are down, the partition stays **offline** until an ISR member comes back. **Data consistency is preserved** but availability is lost. |
| `unclean.leader.election.enable=true` | An out-of-sync replica can become leader. The partition stays **available** but messages that were only on the old leader are **permanently lost**. |

This is the classic **consistency vs. availability** trade-off (CAP theorem in practice).

**Recommendation:** Keep it `false` for critical data. Set it to `true` only for topics where availability matters more than data loss (e.g., metrics, logs).

### 3.7 min.insync.replicas and Its Interaction with acks=all

`min.insync.replicas` (topic or broker-level config) specifies the minimum number of replicas that must be in the ISR for a produce request with `acks=all` to succeed.

**Common production setup:**
```
replication.factor = 3
min.insync.replicas = 2
acks = all
```

This means:
- Each partition has 3 replicas.
- A produce succeeds only if at least 2 replicas (including the leader) have the data.
- This can tolerate **1 broker failure** without data loss AND without unavailability.

```mermaid
flowchart TD
    subgraph Scenario1["Normal: All 3 brokers up"]
        S1["ISR = {B1, B2, B3}<br/>min.insync.replicas = 2<br/>Produce: SUCCESS"]
    end
    subgraph Scenario2["1 broker down"]
        S2["ISR = {B1, B2}<br/>min.insync.replicas = 2<br/>Produce: SUCCESS"]
    end
    subgraph Scenario3["2 brokers down"]
        S3["ISR = {B1}<br/>min.insync.replicas = 2<br/>Produce: NOT_ENOUGH_REPLICAS"]
    end

    Scenario1 -->|"Broker 3 fails"| Scenario2
    Scenario2 -->|"Broker 2 fails"| Scenario3

    style S1 fill:#4caf50,color:#fff
    style S2 fill:#ff9800,color:#fff
    style S3 fill:#f44336,color:#fff
```

**The formula for fault tolerance:**
- Can tolerate `replication.factor - min.insync.replicas` broker failures while still accepting writes.
- Can tolerate `replication.factor - 1` broker failures while still serving reads (as long as the leader is up).

---

## 4. Controller

The controller is one of the brokers in the cluster that takes on **additional responsibilities** for managing the cluster state.

### 4.1 What the Controller Does

| Responsibility | Description |
|---------------|-------------|
| **Partition leader election** | When a broker fails, the controller elects new leaders for all partitions that had leaders on that broker. |
| **ISR management** | Receives ISR change notifications and updates cluster metadata. |
| **Topic creation/deletion** | Processes topic operations, assigns partitions to brokers. |
| **Replica reassignment** | Orchestrates partition reassignment when rebalancing the cluster. |
| **Broker lifecycle** | Detects broker failures and additions, triggers appropriate actions. |
| **Metadata propagation** | Sends `UpdateMetadata` and `LeaderAndIsr` requests to all brokers to keep them in sync. |

### 4.2 Controller Election (ZooKeeper-based)

In ZooKeeper mode:

1. All brokers attempt to create an **ephemeral znode** at `/controller` in ZooKeeper.
2. The first broker to succeed becomes the controller.
3. All other brokers set a **watch** on `/controller` to be notified if it disappears.
4. If the controller broker crashes, ZK deletes the ephemeral node, watches fire, and all brokers race to create `/controller` again.

```mermaid
flowchart TD
    subgraph ZooKeeper
        ZK_CTRL["/controller<br/>(ephemeral znode)<br/>broker.id = 1"]
    end

    subgraph Cluster
        B1["Broker 1<br/>CONTROLLER"]
        B2["Broker 2<br/>(watching /controller)"]
        B3["Broker 3<br/>(watching /controller)"]
    end

    B1 -.->|"Created ephemeral<br/>znode"| ZK_CTRL
    B2 -.->|"Watch"| ZK_CTRL
    B3 -.->|"Watch"| ZK_CTRL

    style B1 fill:#4caf50,color:#fff
```

### 4.3 Partition Leader Election

When a broker fails and the controller detects it, the controller must elect new leaders for every partition that had its leader on the failed broker.

**Election algorithm (simplified):**

1. For each affected partition, get the current ISR list.
2. Pick the **first replica in the ISR** that is alive as the new leader.
3. If no ISR member is alive and `unclean.leader.election.enable=true`, pick any alive replica.
4. Send `LeaderAndIsr` requests to the new leaders and followers.
5. Send `UpdateMetadata` requests to all brokers so they know the new leaders.

```mermaid
sequenceDiagram
    participant ZK as ZooKeeper
    participant Controller as Controller (Broker 1)
    participant B2 as Broker 2
    participant B3 as Broker 3

    Note over B3: Broker 3 crashes!
    ZK->>Controller: Broker 3 session expired<br/>(ephemeral znode deleted)
    Controller->>Controller: Determine affected partitions<br/>Elect new leaders from ISR
    Controller->>B2: LeaderAndIsr request<br/>(you are now leader for partition X)
    Controller->>B2: UpdateMetadata request
    Note over Controller: Also updates own metadata
    Note over B2: Broker 2 begins accepting<br/>produce/fetch for partition X
```

### 4.4 Controller Epoch

The **controller epoch** is a monotonically increasing integer, incremented every time a new controller is elected. It serves as a **fencing token** to prevent "zombie controllers" (a controller that was supposed to be dead but is still sending commands).

Every request from the controller includes the controller epoch. Brokers reject any request with an epoch lower than the latest one they have seen.

### 4.5 Handling Broker Failures

When a broker fails:

1. **Detection:** In ZK mode, the ephemeral znode at `/brokers/ids/<id>` is deleted. In KRaft mode, the broker's session expires.
2. **Controller action:**
   - Remove the broker from the "live brokers" set.
   - For each partition where the failed broker was the leader, elect a new leader from the ISR.
   - For each partition where the failed broker was a follower, remove it from the ISR.
   - Propagate metadata updates to all remaining brokers.
3. **Client impact:**
   - Producers get `NotLeaderOrFollower` errors and refresh metadata.
   - Consumers get the same errors and also refresh metadata.
   - With proper retries configured, clients recover automatically.

---

## 5. ZooKeeper's Role (Legacy)

Apache ZooKeeper was Kafka's external dependency for cluster coordination from the very beginning until KRaft mode became production-ready.

### 5.1 What ZooKeeper Stored

```
/kafka (root, configurable via chroot)
  |
  +-- /brokers
  |     +-- /ids
  |     |     +-- /0  (ephemeral: broker 0 registration)
  |     |     +-- /1  (ephemeral: broker 1 registration)
  |     |     +-- /2  (ephemeral: broker 2 registration)
  |     +-- /topics
  |     |     +-- /orders
  |     |     |     +-- /partitions
  |     |     |           +-- /0/state  (leader, ISR, epoch)
  |     |     |           +-- /1/state
  |     |     +-- /payments
  |     |           +-- /partitions
  |     |                 +-- /0/state
  |     +-- /seqid
  |
  +-- /controller  (ephemeral: current controller broker ID)
  +-- /controller_epoch  (persistent: current epoch)
  |
  +-- /admin
  |     +-- /delete_topics
  |     +-- /reassign_partitions
  |     +-- /preferred_replica_election
  |
  +-- /config
  |     +-- /topics
  |     +-- /clients
  |     +-- /brokers
  |     +-- /users
  |
  +-- /consumers (legacy, pre-0.9 consumer group storage)
  |
  +-- /isr_change_notification
  +-- /log_dir_event_notification
```

### 5.2 Why Kafka Is Moving Away from ZooKeeper

| Problem | Description |
|---------|-------------|
| **Operational complexity** | Running a ZK cluster alongside a Kafka cluster doubles the operational burden. |
| **Scalability limit** | ZK becomes a bottleneck at scale. Metadata updates (ISR changes, leader elections) put heavy load on ZK, limiting Kafka to ~200,000 partitions per cluster. |
| **Dual-system expertise** | Operators need to understand and tune both Kafka AND ZooKeeper. |
| **Split-brain risks** | ZK session timeouts can cause false failure detections. |
| **Slow controller failover** | New controller must read all metadata from ZK, which can take minutes with many partitions. |
| **Security surface** | ZK has its own authentication/authorization system, adding another attack surface. |

See [KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum) for the full motivation.

---

## 6. KRaft Overview

> **Note:** KRaft is covered in full detail in [Module 11 - KRaft Mode](../module-11-kraft-mode/). This section provides a high-level overview.

### 6.1 KRaft Consensus Protocol

KRaft (Kafka Raft) is Kafka's implementation of the Raft consensus protocol, adapted for Kafka's specific needs.

**Key design:**

- A subset of brokers are designated as **controllers** (typically 3 or 5 for quorum).
- One controller is the **active controller** (leader); the rest are **standby controllers** (followers).
- The active controller stores all cluster metadata in an internal topic called `__cluster_metadata` (partition 0).
- All metadata changes (topic creation, ISR changes, leader elections) are written as records to this metadata log.
- Standby controllers replicate this log using the Raft protocol.
- Regular brokers fetch metadata from the active controller, similar to how consumers fetch from a topic.

```mermaid
flowchart TD
    subgraph ControllerQuorum["Controller Quorum"]
        AC["Active Controller<br/>(Raft Leader)"]
        SC1["Standby Controller 1<br/>(Raft Follower)"]
        SC2["Standby Controller 2<br/>(Raft Follower)"]
    end

    subgraph MetadataLog["__cluster_metadata"]
        ML["Metadata Log<br/>(Raft Log)"]
    end

    subgraph Brokers["Data Brokers"]
        B1["Broker 1"]
        B2["Broker 2"]
        B3["Broker 3"]
    end

    AC -->|"Write"| ML
    SC1 -.->|"Replicate (Raft)"| ML
    SC2 -.->|"Replicate (Raft)"| ML
    B1 & B2 & B3 -->|"Fetch metadata"| AC

    style AC fill:#4caf50,color:#fff
```

### 6.2 Metadata as a Log

The core insight of KRaft is: **treat metadata the same way Kafka treats data -- as a log.**

Benefits:
- **Event sourcing for metadata:** The full history of every metadata change is preserved.
- **Fast controller failover:** Standby controllers already have the metadata log replicated. Failover is near-instant (milliseconds, not minutes).
- **Scalable:** Can support millions of partitions because metadata propagation uses the same efficient mechanisms as data replication.
- **Snapshots:** Periodic snapshots of the metadata log prevent unbounded growth, similar to log compaction.

---

## 7. Producer-Broker Interaction

### 7.1 Produce Request Flow

```mermaid
sequenceDiagram
    participant Producer
    participant Broker as Leader Broker
    participant Disk as Log Segment
    participant PageCache as Page Cache
    participant Follower1 as Follower 1
    participant Follower2 as Follower 2

    Producer->>Broker: ProduceRequest<br/>(topic, partition, records, acks)
    Broker->>Broker: Validate request<br/>(auth, partition exists, etc.)
    Broker->>PageCache: Append records to active segment
    PageCache->>Disk: Async flush (OS-managed)

    alt acks=0
        Note over Producer,Broker: No response sent
    else acks=1
        Broker->>Producer: ProduceResponse (success)
    else acks=all
        Note over Broker: Enter Purgatory<br/>(wait for ISR to replicate)
        Follower1->>Broker: Fetch request
        Broker->>Follower1: New records
        Follower2->>Broker: Fetch request
        Broker->>Follower2: New records
        Note over Broker: All ISR caught up
        Broker->>Producer: ProduceResponse (success)
    end
```

### 7.2 Batching at the Broker Level

The producer already batches records on the client side. At the broker:

1. The `ProduceRequest` contains one or more record batches per partition.
2. The broker appends the entire batch as a single write operation to the log segment.
3. The batch is stored **as-is** on disk -- the broker does not decompress/recompress (unless `message.format.version` requires down-conversion).
4. This means a batch with 1000 records is a single sequential write, not 1000 random writes.

### 7.3 How acks Work at the Broker Level

| acks | Broker Behavior |
|------|----------------|
| `0` | Broker does not even send a response. Fire-and-forget. Fastest but can lose data silently. |
| `1` | Broker responds as soon as the leader has written to its local log (page cache). Data could be lost if the leader crashes before followers replicate. |
| `all` / `-1` | Broker puts the request in **Purgatory**. The delayed operation completes when all ISR members have fetched and written the data, OR when `request.timeout.ms` expires (resulting in an error). |

---

## 8. Consumer-Broker Interaction

### 8.1 Fetch Request Flow

```mermaid
sequenceDiagram
    participant Consumer
    participant Broker as Leader Broker
    participant PageCache as Page Cache
    participant Disk as Log Segment

    Consumer->>Broker: FetchRequest<br/>(topic, partition, fetch_offset,<br/>max_bytes, min_bytes, max_wait)
    Broker->>Broker: Validate request
    Broker->>PageCache: Read data from offset

    alt Data in page cache
        PageCache->>Broker: Data (zero-copy possible)
    else Data not in cache
        Disk->>PageCache: Load from disk
        PageCache->>Broker: Data
    end

    alt Enough data available (>= fetch.min.bytes)
        Broker->>Consumer: FetchResponse (records)
    else Not enough data
        Note over Broker: Enter Purgatory<br/>(wait up to fetch.max.wait.ms)
        Note over Broker: New data arrives or timer fires
        Broker->>Consumer: FetchResponse<br/>(records or empty)
    end
```

### 8.2 Consumer Group Coordination Protocol

Consumer group management is one of the most complex protocols in Kafka. It is handled by the **Group Coordinator**, which is a specific broker in the cluster.

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant GC as Group Coordinator
    participant CL as Consumer Leader (C1)

    Note over C1,GC: Phase 1: Find Coordinator
    C1->>GC: FindCoordinatorRequest(group.id)
    GC->>C1: FindCoordinatorResponse(coordinator = Broker 2)

    Note over C1,GC: Phase 2: Join Group
    C1->>GC: JoinGroupRequest(group.id, protocols, member.id)
    C2->>GC: JoinGroupRequest(group.id, protocols, member.id)
    Note over GC: Wait for all consumers<br/>(up to session.timeout.ms)
    GC->>C1: JoinGroupResponse<br/>(leader=C1, members=[C1,C2])
    GC->>C2: JoinGroupResponse<br/>(leader=C1, members=[])

    Note over CL,GC: Phase 3: Sync Group
    CL->>CL: Run partition assignment<br/>(RangeAssignor/RoundRobin/etc.)
    CL->>GC: SyncGroupRequest(assignments)
    C2->>GC: SyncGroupRequest(empty)
    GC->>C1: SyncGroupResponse(your partitions: [0,1])
    GC->>C2: SyncGroupResponse(your partitions: [2,3])

    Note over C1,GC: Phase 4: Heartbeat Loop
    loop Every heartbeat.interval.ms
        C1->>GC: HeartbeatRequest
        GC->>C1: HeartbeatResponse
        C2->>GC: HeartbeatRequest
        GC->>C2: HeartbeatResponse
    end
```

**The four phases:**

1. **FindCoordinator:** The consumer sends a `FindCoordinator` request to any broker. The coordinator for a group is determined by: `hash(group.id) % __consumer_offsets partition count`. The broker that leads that `__consumer_offsets` partition is the coordinator.

2. **JoinGroup:** All consumers in the group send `JoinGroup` requests to the coordinator. The coordinator picks one consumer as the **group leader** (typically the first to join). The leader receives the full member list; others get an empty list.

3. **SyncGroup:** The group leader runs the partition assignment algorithm (e.g., `RangeAssignor`, `RoundRobinAssignor`, `StickyAssignor`, `CooperativeStickyAssignor`) and sends the assignments back to the coordinator via `SyncGroup`. The coordinator distributes the assignments to all members.

4. **Heartbeat:** Consumers send periodic heartbeats to the coordinator to prove they are alive. If a consumer misses heartbeats for `session.timeout.ms`, the coordinator triggers a rebalance.

### 8.3 Group Coordinator

The Group Coordinator is not a separate process -- it is a role played by a specific broker.

**Which broker is the coordinator?**

```
partition = abs(hash(group.id)) % num_partitions(__consumer_offsets)
coordinator = leader of that __consumer_offsets partition
```

The `__consumer_offsets` topic has 50 partitions by default (`offsets.topic.num.partitions`), so there are up to 50 different coordinator brokers in a cluster, distributing the load.

### 8.4 __consumer_offsets Topic Internals

This internal topic stores two types of data:

**1. Offset Commits (cleanup.policy=compact)**

| Field | Description |
|-------|-------------|
| **Key** | `(group.id, topic, partition)` |
| **Value** | `(offset, metadata, commit_timestamp, expire_timestamp)` |

When a consumer calls `commitSync()` or `commitAsync()`, it sends an `OffsetCommit` request to the group coordinator, which writes a record to `__consumer_offsets`.

Because the topic uses **log compaction**, only the latest offset per (group, topic, partition) is retained.

**2. Group Metadata**

| Field | Description |
|-------|-------------|
| **Key** | `(group.id)` -- special group metadata key |
| **Value** | `(protocol_type, generation_id, protocol, leader, members[])` |

This stores the group's current membership, assignment, and generation. It is updated on every rebalance.

**Practical details:**
- Default replication factor: 3 (`offsets.topic.replication.factor`).
- Default partitions: 50 (`offsets.topic.num.partitions`).
- The topic is auto-created when the first consumer group is formed.
- You can read it (for debugging) with: `kafka-console-consumer.sh --topic __consumer_offsets --formatter "kafka.coordinator.group.GroupMetadataManager\$OffsetsMessageFormatter"`.

---

## 9. Why Kafka is Fast

This section ties together all the performance concepts scattered throughout this module.

```mermaid
flowchart TD
    FAST["Why Kafka is Fast"]

    SEQ["Sequential I/O<br/>Append-only log<br/>No random seeks"]
    ZC["Zero-Copy Transfer<br/>sendfile() syscall<br/>Data stays in kernel"]
    PC["Page Cache<br/>OS manages caching<br/>No GC pressure"]
    BATCH["Batching<br/>Producer + broker + consumer<br/>Amortized overhead"]
    COMP["Compression<br/>Batch-level compression<br/>Reduced I/O + network"]
    PART["Partitioning<br/>Parallelism across<br/>brokers + consumers"]
    SPARSE["Sparse Indexing<br/>Binary search + mmap<br/>Fast lookups"]

    FAST --> SEQ
    FAST --> ZC
    FAST --> PC
    FAST --> BATCH
    FAST --> COMP
    FAST --> PART
    FAST --> SPARSE
```

### 9.1 Sequential Disk I/O

As discussed in Section 2.8, Kafka's append-only log structure ensures all writes are sequential. Sequential writes on a modern HDD achieve 100-200 MB/s, which is within the same order of magnitude as sequential reads from memory.

**Key insight:** Kafka does not use `fsync` on every write. Writes go to the OS page cache and are flushed to disk asynchronously. This means "disk writes" are actually memory writes most of the time.

### 9.2 Zero-Copy (OS-level sendfile)

As discussed in Section 2.6, when serving consumer fetch requests, Kafka uses `java.nio.channels.FileChannel.transferTo()`, which maps to the Linux `sendfile()` system call. This eliminates two unnecessary copies between kernel space and user space.

**Impact:** In benchmarks, zero-copy can improve consumer throughput by 2-4x compared to traditional read/write.

### 9.3 Page Cache

As discussed in Section 2.7, Kafka leverages the OS page cache instead of maintaining an application-level cache. Benefits:
- Consumers reading recent data (the common case) are reading from memory.
- No GC overhead from caching data in the JVM heap.
- Cache survives process restarts.

### 9.4 Batching and Compression

Batching happens at multiple levels:

| Level | Mechanism | Benefit |
|-------|-----------|---------|
| **Producer** | `batch.size`, `linger.ms` | Fewer network requests, better compression ratio. |
| **Broker** | Writes entire batch as one operation | One disk I/O per batch, not per message. |
| **Consumer** | `fetch.min.bytes`, `fetch.max.wait.ms` | Fewer fetch requests, larger payloads. |
| **Replication** | Followers fetch in batches | Efficient inter-broker communication. |

**Compression** (`compression.type`): lz4, snappy, zstd, gzip. Compression is applied per batch, not per message. Larger batches compress better. The broker stores compressed batches as-is on disk and sends them compressed to consumers. Decompression happens only at the consumer. This means compression reduces disk I/O, network bandwidth, and storage simultaneously.

### 9.5 Partitioning for Parallelism

Partitions enable horizontal scaling:
- Multiple brokers serve different partitions in parallel.
- Multiple consumers in a group read from different partitions in parallel.
- A topic with 12 partitions across 3 brokers means 3 brokers handle writes in parallel, and up to 12 consumers can read in parallel.

This is fundamentally different from traditional message brokers (e.g., RabbitMQ) where a single queue is handled by a single node.

---

## Key Takeaways

| Concept | Why It Matters |
|---------|---------------|
| Reactor pattern (Acceptor -> Processor -> IO threads) | Explains how Kafka handles 100K+ connections efficiently. |
| Log segments + sparse indexes | Explains how Kafka achieves O(1) writes and fast reads on disk. |
| ISR + High Watermark | The foundation of Kafka's durability guarantees. |
| Controller | The brain of the cluster; understanding it is critical for debugging failures. |
| Zero-copy + page cache + sequential I/O | Explains Kafka's legendary throughput. |
| Consumer group coordination protocol | Explains rebalancing behavior (and why it can be slow). |
| `__consumer_offsets` | Demystifies where consumer state lives. |

---

## References and Further Reading

- [Apache Kafka Documentation - Design](https://kafka.apache.org/documentation/#design)
- [Apache Kafka Documentation - Implementation](https://kafka.apache.org/documentation/#implementation)
- [KIP-5: Purgatory Redesign (Timing Wheel)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-5+-+Purgatory+Redesign)
- [KIP-101: Leader Epoch for Log Truncation](https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)
- [KIP-392: Allow consumers to fetch from closest replica](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica)
- [KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)
- [Jay Kreps - The Log: What every software engineer should know about real-time data's unifying abstraction](https://engineering.linkedin.com/distributed-systems/log-what-every-software-engineer-should-know-about-real-time-datas-unifying)
- [Kafka: a Distributed Messaging System for Log Processing (original paper)](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf)
- [Kafka source code: LogSegment.scala](https://github.com/apache/kafka/blob/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java)
- [Kafka source code: ReplicaManager.scala](https://github.com/apache/kafka/blob/trunk/core/src/main/scala/kafka/server/ReplicaManager.scala)

---

**Next Module:** [Module 05 - Advanced Producers](../module-05-advanced-producers/) -- Deep dive into idempotent producers, transactions, and custom partitioners.
