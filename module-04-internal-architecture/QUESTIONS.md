# Module 04 - Questions: Kafka Internal Architecture

---

## Section 1: Conceptual Questions (15 Questions)

### Storage Internals

**Q1. [Medium] How does Kafka find a specific message by offset in a partition with millions of messages?**

<details>
<summary>Hint</summary>
Think about three steps: segment selection, index lookup, and linear scan. What data structure is used in each step?
</details>

<details>
<summary>Answer</summary>

Kafka uses a three-step process:

1. **Binary search on segment file names:** Each segment file is named with its base offset (e.g., `00000000000004932100.log`). Kafka does a binary search to find the segment whose base offset is the largest value less than or equal to the target offset.

2. **Binary search on the `.index` file:** The `.index` file maps relative offsets to physical byte positions in the `.log` file. Kafka binary-searches for the largest indexed offset less than or equal to the target relative offset (`target_offset - base_offset`). The index is memory-mapped (mmap) so this is very fast.

3. **Linear scan in the `.log` file:** Starting from the physical position found in step 2, Kafka scans forward through record batches until it finds the target offset. This scan is bounded by `log.index.interval.bytes` (default 4096 bytes), so it is very short.

The result is O(log n) for the binary searches plus a bounded O(1) scan.
</details>

---

**Q2. [Medium] Why is the `.index` file sparse rather than having an entry for every offset? What are the trade-offs?**

<details>
<summary>Hint</summary>
Consider memory usage, write overhead, and lookup speed. What config controls the sparsity?
</details>

<details>
<summary>Answer</summary>

The index is sparse (one entry per `log.index.interval.bytes`, default 4KB of log data) for several reasons:

**Benefits of sparse indexing:**
- **Smaller index files:** A dense index for a topic with billions of messages would require gigabytes of index data. A sparse index is orders of magnitude smaller.
- **Fits in memory:** Sparse index files are memory-mapped. Keeping them small means they reliably fit in RAM.
- **Lower write overhead:** Only one index entry per ~4KB of data, instead of one per message.

**Trade-off:**
- After the index lookup, Kafka must do a short linear scan through up to `log.index.interval.bytes` of data. This is a small constant cost (microseconds) that is negligible compared to the network round-trip time.

You can tune `log.index.interval.bytes` -- smaller values create denser indexes (faster lookups, larger index files), larger values create sparser indexes (slightly slower lookups, smaller index files).
</details>

---

**Q3. [Hard] Explain the difference between log compaction and log retention. When would you use each? Can you use both simultaneously?**

<details>
<summary>Hint</summary>
Think about what each strategy preserves. Consider changelog topics vs event streams. What does `cleanup.policy=compact,delete` do?
</details>

<details>
<summary>Answer</summary>

**Log retention (`cleanup.policy=delete`):**
- Deletes entire segments older than `retention.ms` or when total size exceeds `retention.bytes`.
- All messages in a deleted segment are gone, regardless of their keys.
- Use case: Event streams where old events become irrelevant (logs, metrics, click events).

**Log compaction (`cleanup.policy=compact`):**
- Keeps the **latest value for each key**, discards older values.
- Messages are never deleted based on time (unless combined with delete).
- Use case: Changelog/state-store topics where you need the current state (database CDC, Kafka Streams state stores, configuration topics).

**Using both (`cleanup.policy=compact,delete`):**
- First, compaction runs to keep only the latest value per key.
- Then, retention deletes compacted segments that are older than `retention.ms`.
- Use case: You want the latest state but also do not want to keep data forever (e.g., a changelog for entities that can be deleted and should eventually be cleaned up completely).

The `__consumer_offsets` topic uses `compact` because Kafka only needs the latest committed offset per (group, topic, partition).
</details>

---

**Q4. [Easy] Why does Kafka use the OS page cache instead of maintaining its own in-process cache (like most databases do)?**

<details>
<summary>Hint</summary>
Think about: JVM garbage collection, process restarts, double-buffering, and who manages memory better -- the OS or the application.
</details>

<details>
<summary>Answer</summary>

Four key reasons:

1. **No GC pressure:** Caching gigabytes of data in the JVM heap would cause severe garbage collection pauses at high throughput. The page cache is managed by the OS kernel, outside the JVM.

2. **Survives process restarts:** If the Kafka broker crashes and restarts, the OS page cache is still warm. A JVM heap cache would be cold, causing a performance cliff after restart.

3. **No double-buffering:** The OS always caches file reads in the page cache. If Kafka also cached data in the JVM, the same data would exist in two places -- wasting memory.

4. **OS is better at memory management:** The OS uses sophisticated LRU eviction and can use ALL free RAM on the machine. Kafka would need to implement its own cache management logic, which would be inferior.

This is why Kafka brokers are given a small JVM heap (6-12 GB) but large total RAM (32-64 GB). The difference goes to the page cache.
</details>

---

**Q5. [Medium] Explain zero-copy transfer in Kafka. When does it apply, and when does it NOT apply?**

<details>
<summary>Hint</summary>
Think about the `sendfile()` system call, what happens with SSL/TLS, and where data needs to be in user space.
</details>

<details>
<summary>Answer</summary>

**Zero-copy** means transferring data from disk to network without copying it through user-space memory. Kafka uses `FileChannel.transferTo()` (Java NIO), which maps to the `sendfile()` system call on Linux.

**Normal transfer:** Disk -> Kernel Read Buffer -> User-Space App Buffer -> Kernel Socket Buffer -> NIC (4 copies, 4 context switches).

**Zero-copy:** Disk -> Kernel Read Buffer (Page Cache) -> NIC (2 copies, 2 context switches). Data never enters user space.

**When it applies:**
- Consumer fetch requests reading data from the log and sending it over a PLAINTEXT connection.
- Follower replication fetch requests over PLAINTEXT.

**When it does NOT apply:**
- **SSL/TLS connections:** Encryption must happen in user space (or via kernel TLS offload, which is not common). Data must be copied to user space for encryption, negating zero-copy.
- **Message down-conversion:** If a consumer uses an older message format version, the broker must convert records in user space.
- **Compressed data that needs re-compression:** Rare, but if broker-side compression is configured differently from producer-side.

Zero-copy typically improves consumer throughput by 2-4x.
</details>

---

### Replication and Durability

**Q6. [Hard] A topic has `replication.factor=3`, `min.insync.replicas=2`, and producers use `acks=all`. Broker 2 goes down. What happens to produces? What happens to consumes? What if Broker 3 also goes down?**

<details>
<summary>Hint</summary>
Think about ISR size vs min.insync.replicas, and what happens to the leader.
</details>

<details>
<summary>Answer</summary>

**Broker 2 goes down (1 of 3 brokers):**
- ISR shrinks from {B1, B2, B3} to {B1, B3}.
- ISR size = 2, which equals `min.insync.replicas=2`.
- **Produces succeed:** The leader (if it is B1 or B3) can still get acknowledgment from 2 ISR members.
- **Consumes succeed:** As long as the leader is alive, consumers can read.
- If Broker 2 was the leader for some partitions, the controller elects a new leader from the ISR (B1 or B3).

**Broker 3 also goes down (2 of 3 brokers):**
- ISR shrinks to {B1} (only if B1 is the leader).
- ISR size = 1, which is less than `min.insync.replicas=2`.
- **Produces FAIL** with `NotEnoughReplicasException`. The broker cannot guarantee the data is replicated to 2 replicas.
- **Consumes still succeed** (if B1 is the leader). Consumers can read already-committed data.
- The partition is effectively **read-only** until another broker rejoins the ISR.

**Formula:** With `RF=3, min.insync.replicas=2`, you can tolerate `RF - min.insync.replicas = 1` broker failure for writes, and `RF - 1 = 2` broker failures for reads.
</details>

---

**Q7. [Hard] Explain the difference between High Watermark (HW) and Log End Offset (LEO). Why can consumers only read up to the HW?**

<details>
<summary>Hint</summary>
Think about what happens if the leader crashes and a message above the HW is exposed to a consumer.
</details>

<details>
<summary>Answer</summary>

**Log End Offset (LEO):** The offset of the next message to be written. Each replica (leader and followers) has its own LEO.

**High Watermark (HW):** `HW = min(LEO of all ISR members)`. It represents the highest offset that has been replicated to ALL ISR members. It is maintained by the leader.

**Why consumers can only read up to HW:**

If the leader exposed messages between HW and its LEO to consumers:
1. A consumer reads message at offset 100 (above HW, not yet replicated to followers).
2. The leader crashes before followers replicate offset 100.
3. A follower becomes the new leader. It does NOT have offset 100.
4. The new leader assigns offset 100 to a completely different message.
5. The consumer has read a "phantom" message that no longer exists, and the offset it committed is now associated with a different message.

By restricting reads to the HW, Kafka guarantees that every message a consumer reads has been safely replicated and will survive a leader failure.
</details>

---

**Q8. [Medium] What is the leader epoch, and what problem does it solve?**

<details>
<summary>Hint</summary>
Think about what happens when a broker that was the old leader comes back online. How does it know which messages in its log are valid?
</details>

<details>
<summary>Answer</summary>

The **leader epoch** is a monotonically increasing integer, incremented every time a new leader is elected for a partition. It is stored in the `leader-epoch-checkpoint` file.

**Problem it solves: Log divergence after leader change.**

Before leader epochs, Kafka used the HW for log truncation. This could cause data loss in edge cases:

1. Leader A has offsets 0-10, HW=8. Follower B has 0-8.
2. A crashes. B becomes leader (epoch increments).
3. B receives new messages at offsets 9-12 (different from A's 9-10).
4. A comes back. Its log has offsets 9-10 that are different from the new leader's.

**With leader epochs:** When A comes back, it sends an `OffsetsForLeaderEpoch` request to B, asking "what was the end offset for epoch 0?" B responds with the offset where epoch 0 ended. A truncates its log to that point, discarding its divergent offsets 9-10, and then begins fetching from B.

This was introduced in KIP-101.
</details>

---

**Q9. [Easy] What is unclean leader election? Why is it disabled by default since Kafka 0.11?**

<details>
<summary>Hint</summary>
Think about what happens when all ISR members are down and an out-of-sync replica becomes leader.
</details>

<details>
<summary>Answer</summary>

**Unclean leader election** (`unclean.leader.election.enable=true`) allows a replica that is NOT in the ISR to become the partition leader when all ISR members are unavailable.

**Why it is dangerous:**
- An out-of-sync replica is behind the leader. It is missing messages that were committed (acknowledged to producers).
- When it becomes leader, those missing messages are permanently lost.
- New messages written to the new leader will reuse the offsets of the lost messages, causing offset inconsistency.

**Why it was disabled by default (since 0.11):**
- Data loss is generally worse than temporary unavailability for most use cases.
- With `unclean.leader.election.enable=false`, if all ISR members are down, the partition becomes unavailable (no reads or writes) until an ISR member comes back.
- This preserves the guarantee that committed messages are never lost.

**When to enable it:**
- Topics where availability matters more than consistency (e.g., metrics, non-critical logs).
- Never enable it for financial transactions, order processing, or any data where loss is unacceptable.
</details>

---

### Broker Architecture

**Q10. [Medium] Describe the Kafka broker request handling pipeline. What is the role of each component (Acceptor, Processor, Request Queue, I/O Thread, Response Queue)?**

<details>
<summary>Hint</summary>
Think about the Reactor pattern. Which threads handle network I/O vs disk I/O?
</details>

<details>
<summary>Answer</summary>

Kafka uses the **Reactor pattern**:

1. **Acceptor Thread** (1 per listener): Listens on the broker port (e.g., 9092). Accepts new TCP connections and assigns them to Processor threads using round-robin.

2. **Processor Threads** (a.k.a. Network Threads, `num.network.threads` per listener, default 3): Each handles many connections using Java NIO Selectors. They read complete requests from sockets and place them on the Request Queue. They also read responses from their Response Queue and write them back to client sockets.

3. **Request Queue** (shared, bounded by `queued.max.requests`): A single `ArrayBlockingQueue` shared by all Processors and I/O Threads. Acts as the bridge between network I/O and request processing.

4. **I/O Threads** (a.k.a. KafkaRequestHandlers, `num.io.threads`, default 8): Dequeue requests from the Request Queue, process them (disk reads/writes, metadata operations), and place responses on the originating Processor's Response Queue.

5. **Response Queue** (1 per Processor): Holds responses waiting to be sent back to clients. Each Processor has its own response queue to avoid contention.

**Tuning signals:**
- High `RequestQueueTimeMs` -> increase `num.io.threads` (bottleneck: processing).
- High `ResponseQueueTimeMs` -> increase `num.network.threads` (bottleneck: network sending).
</details>

---

**Q11. [Hard] What is Purgatory in Kafka? Give two examples of operations that use Purgatory and explain why.**

<details>
<summary>Hint</summary>
Think about operations that cannot be completed immediately. What would happen if the I/O thread just blocked and waited?
</details>

<details>
<summary>Answer</summary>

**Purgatory** is Kafka's mechanism for handling delayed operations without blocking I/O threads. It uses a **Hierarchical Timing Wheel** (since KIP-5) for O(1) insertion/deletion.

**Example 1: Produce with `acks=all`**
- The leader writes the message to its local log but must wait for all ISR followers to replicate.
- Instead of blocking the I/O thread (which would waste a thread for potentially hundreds of milliseconds), the request is placed in Purgatory.
- When each follower's fetch catches up, Purgatory checks if all ISR members have acknowledged. When they have, the operation completes and the response is sent.
- If `request.timeout.ms` expires before all ISR members acknowledge, an error response is sent.

**Example 2: Fetch with `fetch.min.bytes`**
- A consumer sends a FetchRequest but the partition does not have enough new data to satisfy `fetch.min.bytes`.
- Instead of returning an empty response immediately, the request enters Purgatory.
- When new data is produced to the partition, Purgatory checks if the waiting fetch can now be satisfied.
- If `fetch.max.wait.ms` expires, the broker returns whatever data is available (possibly empty).

**Why Purgatory matters:** Without it, each delayed operation would block an I/O thread. With `num.io.threads=8`, only 8 operations could be in-flight simultaneously. Purgatory allows thousands of operations to wait concurrently while I/O threads remain free to process other requests.
</details>

---

### Controller and Cluster Management

**Q12. [Medium] What happens step-by-step when a broker in a Kafka cluster fails?**

<details>
<summary>Hint</summary>
Think about: failure detection, controller actions, ISR updates, leader elections, metadata propagation, and client recovery.
</details>

<details>
<summary>Answer</summary>

1. **Failure detection:**
   - **ZK mode:** The failed broker's ephemeral znode at `/brokers/ids/<id>` is deleted after the ZK session timeout. The controller is notified via a watch.
   - **KRaft mode:** The broker's session with the active controller expires.

2. **Controller actions:**
   - Removes the failed broker from the "live brokers" set.
   - For each partition where the failed broker was a **follower**: removes it from the ISR. Updates metadata.
   - For each partition where the failed broker was the **leader**: elects a new leader from the remaining ISR (first alive replica in the ISR list). If no ISR member is alive and `unclean.leader.election.enable=false`, the partition goes offline.

3. **Metadata propagation:**
   - The controller sends `LeaderAndIsr` requests to new leaders and their followers.
   - The controller sends `UpdateMetadata` requests to ALL remaining brokers so they update their metadata caches.

4. **Client recovery:**
   - Producers get `NotLeaderOrFollower` errors on their next request to the failed broker (or to a partition whose leader changed).
   - Producers refresh metadata, discover the new leader, and retry.
   - Consumers similarly get errors, refresh metadata, and continue.
   - With proper `retries` and `retry.backoff.ms` configuration, clients recover automatically within seconds.
</details>

---

**Q13. [Medium] What is the controller epoch, and why is it necessary?**

<details>
<summary>Hint</summary>
Think about "zombie" controllers -- what happens if a controller experiences a long GC pause, loses its ZK session, but then comes back?
</details>

<details>
<summary>Answer</summary>

The **controller epoch** is a monotonically increasing integer, incremented every time a new controller is elected. It is included in every request the controller sends to other brokers.

**Why it is necessary -- the zombie controller problem:**

1. Controller (Broker 1) experiences a long GC pause (or network partition).
2. ZooKeeper session expires. Broker 1's ephemeral `/controller` znode is deleted.
3. Broker 2 becomes the new controller with epoch N+1.
4. Broker 1's GC pause ends. It still thinks it is the controller and tries to send commands (e.g., leader election for some partition).
5. Without epoch checking, brokers would obey Broker 1's stale commands, potentially overriding the new controller's decisions.

**With controller epoch:** Every broker records the highest controller epoch it has seen. When Broker 1 sends a command with epoch N, brokers reject it because they have already seen epoch N+1 from Broker 2.

This is an example of a **fencing token** pattern, a common distributed systems technique.
</details>

---

### Consumer Internals

**Q14. [Hard] Explain the consumer group coordination protocol. What are the four phases, and why is partition assignment done by a consumer (the group leader) instead of by the broker?**

<details>
<summary>Hint</summary>
Think about: FindCoordinator, JoinGroup, SyncGroup, Heartbeat. For the second part, think about extensibility -- what if someone wants a custom assignment strategy?
</details>

<details>
<summary>Answer</summary>

**The four phases:**

1. **FindCoordinator:** The consumer sends a FindCoordinator request to any broker. The broker responds with the identity of the Group Coordinator (the broker that leads the `__consumer_offsets` partition for `hash(group.id) % 50`).

2. **JoinGroup:** All consumers send JoinGroup requests to the coordinator, including their supported assignor protocols. The coordinator waits until all consumers have joined (or `session.timeout.ms` expires), then designates one consumer as the **group leader**. The leader receives the full member list; followers receive empty lists.

3. **SyncGroup:** The group leader runs the partition assignment algorithm (e.g., RangeAssignor, RoundRobinAssignor, StickyAssignor, CooperativeStickyAssignor) and sends the computed assignments to the coordinator via SyncGroup. All consumers (including followers who sent empty SyncGroup requests) receive their partition assignments from the coordinator.

4. **Heartbeat:** Each consumer sends periodic heartbeats to the coordinator (every `heartbeat.interval.ms`). If a consumer misses heartbeats for `session.timeout.ms`, it is considered dead and a rebalance is triggered.

**Why the consumer leader does the assignment (not the broker):**

- **Pluggable assignment strategies:** Users can implement custom `PartitionAssignor` classes. If the broker did assignment, users would need to deploy custom code to the broker, which is operationally difficult and a security risk.
- **Separation of concerns:** The broker just coordinates; the client decides the logic. This allows different consumer groups to use different assignment strategies without broker changes.
- **Extensibility:** Kafka Streams uses a custom assignor (`StreamsPartitionAssignor`) that is aware of state store locality. This would be impossible if assignment were hardcoded in the broker.
</details>

---

**Q15. [Medium] How does the `__consumer_offsets` topic work? What data does it store, and why does it use log compaction?**

<details>
<summary>Hint</summary>
Think about what the key and value of each record are. Why would you want to keep only the latest offset per (group, topic, partition)?
</details>

<details>
<summary>Answer</summary>

The `__consumer_offsets` topic is an internal Kafka topic that stores two types of data:

**1. Offset commits:**
- **Key:** `(group.id, topic, partition)` -- a composite key.
- **Value:** `(offset, metadata_string, commit_timestamp, expire_timestamp)`.
- Written every time a consumer calls `commitSync()` or `commitAsync()`.

**2. Group metadata:**
- **Key:** `(group.id)` with a special marker.
- **Value:** `(protocol_type, generation_id, leader, members, assignments)`.
- Written on every rebalance.

**Configuration:**
- Default 50 partitions (`offsets.topic.num.partitions`).
- Default replication factor 3 (`offsets.topic.replication.factor`).
- Uses `cleanup.policy=compact`.

**Why log compaction:**
- For offset commits, only the **latest** committed offset per (group, topic, partition) matters. Previous offsets are irrelevant.
- Without compaction, the topic would grow unboundedly as consumers commit offsets frequently (every `auto.commit.interval.ms = 5000ms`).
- Log compaction retains only the latest value for each key, keeping the topic compact while preserving all current state.
- After a broker restart, it reads the compacted `__consumer_offsets` topic to rebuild the in-memory offset cache -- compaction makes this fast.
</details>

---

## Section 2: Hands-On Exploration Assignments (5 Assignments)

### Assignment 1: Inspect Log Segments After Producing Varying Batch Sizes

**Difficulty:** Medium

**Objective:** Observe how producer batching affects the physical structure of log segments.

**Steps:**
1. Create a topic `batch-test` with 1 partition and replication factor 1.
2. Produce 100 messages with `batch.size=1` and `linger.ms=0` (minimal batching).
3. Produce 100 messages with `batch.size=65536` and `linger.ms=100` (larger batches).
4. Use `kafka-dump-log.sh --print-data-log` to inspect the `.log` file.
5. Count the number of record batches and note the `count` field in each batch.

**Expected observations:**
- With minimal batching: many batches with `count: 1` (one message per batch).
- With larger batching: fewer batches with `count: N` where N > 1.
- The total `.log` file may be slightly smaller with larger batches due to less batch header overhead.

<details>
<summary>Hint</summary>

Use the kafka-console-producer with `--producer-property batch.size=1` and `--producer-property linger.ms=0` for minimal batching. For larger batching, use `--producer-property batch.size=65536` and `--producer-property linger.ms=100`. You may need to send messages quickly (e.g., via pipe from `seq`) to allow batching to occur.
</details>

---

### Assignment 2: Trigger and Observe ISR Shrink/Expand Cycle

**Difficulty:** Medium

**Objective:** Observe the complete lifecycle of ISR changes when a broker fails and recovers.

**Steps:**
1. Create a topic `isr-test` with 1 partition and replication factor 3.
2. Produce some messages to the topic.
3. Record the current ISR (`kafka-topics --describe`).
4. Stop one of the follower brokers (`docker stop kafka-X`).
5. Continuously monitor the topic description (every 2 seconds).
6. Record the time it takes for the ISR to shrink.
7. Restart the broker (`docker start kafka-X`).
8. Record the time it takes for the ISR to expand back.
9. Check the `leader-epoch-checkpoint` file before and after.

**Expected observations:**
- ISR shrinks after approximately `replica.lag.time.max.ms` (default 30s) or faster if the controller detects the broker failure via session timeout.
- ISR expands back once the restarted broker catches up with replication. This should be fast if there was minimal new data.
- If you stopped the leader, you should see a leader change and a new epoch in the checkpoint file.

<details>
<summary>Hint</summary>

Use `watch -n 2 'docker exec kafka-1 kafka-topics --bootstrap-server kafka-1:29092 --describe --topic isr-test'` to monitor continuously. Note the difference in timing between stopping a follower vs. stopping the leader.
</details>

---

### Assignment 3: Explore the Time Index by Looking Up Messages by Timestamp

**Difficulty:** Hard

**Objective:** Understand how the `.timeindex` file enables time-based lookups.

**Steps:**
1. Create a topic `time-test` with 1 partition.
2. Produce messages at specific intervals (e.g., one batch every 5 seconds, 10 batches total).
3. Use `kafka-dump-log.sh` to inspect the `.timeindex` file and note the timestamp-to-offset mappings.
4. Use `kafka-consumer-groups.sh` with `--reset-offsets --to-datetime` to reset a consumer group's offset to a specific timestamp.
5. Consume from that group and verify which messages you receive.
6. Verify the offset matches what you would predict from the `.timeindex` file.

**Expected observations:**
- The `.timeindex` file contains entries mapping timestamps to offsets.
- The `--to-datetime` reset finds the correct offset by consulting the time index.
- The consumer starts reading from the offset corresponding to the specified timestamp.

<details>
<summary>Hint</summary>

Use `date -u +%Y-%m-%dT%H:%M:%S.000` to get the current UTC timestamp before producing. You can also use `kafka-run-class.sh kafka.tools.GetOffsetShell --topic time-test --time <timestamp_millis>` to look up offsets by timestamp. The `.timeindex` is sparse, so the lookup finds the closest entry and then scans forward.
</details>

---

### Assignment 4: Observe Log Compaction in Action

**Difficulty:** Hard

**Objective:** See log compaction physically reduce the number of records for duplicate keys.

**Steps:**
1. Create a topic `compact-test` with 1 partition, replication factor 1, and `cleanup.policy=compact`.
2. Also set `min.cleanable.dirty.ratio=0.01` and `segment.ms=10000` (small segment time to force segment rolls).
3. Produce 1000 messages where keys cycle through only 10 distinct values (e.g., `key-0` through `key-9`), each with increasing values.
4. Wait for the active segment to roll (10 seconds).
5. Produce a few more messages to trigger the cleaner.
6. Wait for compaction to run (check broker logs for "Cleaner" messages).
7. Use `kafka-dump-log.sh --print-data-log` to inspect the compacted segments.
8. Count the number of unique keys remaining.

**Expected observations:**
- Before compaction: 1000+ records across multiple segments.
- After compaction: Approximately 10 records (one per key) in the compacted (clean) segments, plus any uncompacted records in the active (dirty) segment.
- Offsets are preserved -- the remaining records have their original offsets (not reassigned).

<details>
<summary>Hint</summary>

Compaction does not compact the active segment. You need at least one rolled (closed) segment for compaction to work. Use `segment.ms=10000` or `segment.bytes=1000` to force frequent segment rolls. Check broker logs with `docker logs kafka-1 | grep -i cleaner` to see when compaction runs. You may need to set `log.cleaner.min.compaction.lag.ms=0` to allow immediate compaction of old segments.
</details>

---

### Assignment 5: Trigger a Consumer Group Rebalance and Observe the Coordination Protocol

**Difficulty:** Medium

**Objective:** Watch the JoinGroup/SyncGroup/Heartbeat protocol in action.

**Steps:**
1. Create a topic `rebalance-test` with 6 partitions.
2. Start Consumer 1 in group `rebalance-group`.
3. Describe the group to see all 6 partitions assigned to Consumer 1.
4. Start Consumer 2 in the same group.
5. Describe the group again to see partitions redistributed.
6. Start Consumer 3.
7. Describe the group to see the 6 partitions split 2-2-2.
8. Kill Consumer 2 (Ctrl+C).
9. Observe the rebalance -- Consumer 2's partitions are reassigned to Consumers 1 and 3.

**Expected observations:**
- With 1 consumer: all 6 partitions assigned to it.
- With 2 consumers: 3 partitions each (depends on assignor).
- With 3 consumers: 2 partitions each.
- After killing Consumer 2: the remaining 2 consumers split the 6 partitions (3 each).
- Rebalance time depends on `session.timeout.ms` and `heartbeat.interval.ms`.

<details>
<summary>Hint</summary>

Use `kafka-console-consumer --bootstrap-server kafka-1:29092 --topic rebalance-test --group rebalance-group` to start each consumer (in separate terminals). Use `kafka-consumer-groups --bootstrap-server kafka-1:29092 --describe --group rebalance-group` to observe assignments. The `--verbose` flag gives additional details.
</details>

---

## Section 3: Design Questions (5 Questions)

### Design Q1: Design a Storage Layer for a Streaming Platform

**Difficulty:** Hard

**Scenario:** You are designing a new streaming platform. Your requirements are:
- Must support 1 million messages/second write throughput.
- Messages must be durable (survive single machine failures).
- Consumers must be able to read by offset AND by timestamp.
- Old data should be automatically cleaned up after 7 days.

**Questions:**
1. Would you use a B-tree index, hash index, or log-structured storage? Why?
2. How would you handle the timestamp-based lookup requirement?
3. What replication strategy would you use?
4. How would you handle the 7-day cleanup?

<details>
<summary>Hint</summary>

Think about why Kafka chose its approach. Consider sequential vs random I/O, the role of the OS page cache, sparse indexing vs dense indexing, and ISR-based replication vs quorum-based replication.
</details>

<details>
<summary>Expected Answer Points</summary>

1. **Log-structured storage** (append-only log with sparse indexes), because:
   - Sequential writes are orders of magnitude faster than random writes (B-tree inserts).
   - A hash index cannot support range scans (reading from offset X to Y).
   - Log structure works perfectly with the OS page cache and enables zero-copy.

2. **Timestamp-based lookup:** Maintain a separate sparse timestamp-to-offset index (like Kafka's `.timeindex`). Binary search the index to find the approximate offset, then scan forward. Alternatively, maintain a full timestamp index, but this increases storage and write overhead.

3. **ISR-based replication** (like Kafka) rather than Raft-style quorum, because:
   - ISR dynamically adjusts to slow replicas without reducing throughput.
   - In a quorum system (e.g., majority writes), the write latency is always bounded by the slowest majority member. With ISR, a slow replica is removed from the ISR, and writes continue with the remaining fast replicas.

4. **Segment-based retention:** Divide the log into segments. A background thread periodically checks if all messages in a segment are older than 7 days. If so, delete the entire segment. This is more efficient than per-message deletion.
</details>

---

### Design Q2: Failure Scenario Analysis

**Difficulty:** Hard

**Scenario:** You have a 3-broker Kafka cluster with the following configuration:
- Topic `orders` with 6 partitions, `replication.factor=3`, `min.insync.replicas=2`.
- Producers use `acks=all`.
- Consumers use `auto.offset.reset=latest`.

**Walk through what happens in each failure scenario:**

1. Broker 2 loses network connectivity for 45 seconds, then recovers.
2. Broker 1 (which is the controller) has a full disk.
3. All three brokers restart simultaneously (power outage).
4. A producer sends a message, gets an ack, but the leader crashes 100ms later.

<details>
<summary>Hint</summary>

For each scenario, trace through: failure detection, controller actions, ISR changes, client impact, and recovery. For scenario 4, think about the High Watermark.
</details>

<details>
<summary>Expected Answer Points</summary>

**Scenario 1: Broker 2 network outage for 45 seconds**
- After `replica.lag.time.max.ms` (30s default), Broker 2 is removed from ISR for all partitions it follows.
- Partitions where Broker 2 was leader get new leaders elected from ISR.
- Producers may see brief errors during the leader election, but retry automatically.
- After 45s, Broker 2 reconnects, fetches missed data, catches up, and rejoins ISR.
- Leadership does NOT automatically move back (unless auto leader rebalance is enabled or manual preferred election is triggered).

**Scenario 2: Broker 1 (controller) full disk**
- Broker 1 cannot write to its log directories. Partitions it leads will fail produce requests with `KAFKA_STORAGE_ERROR`.
- If the controller functionality itself is affected, it may crash or become unresponsive.
- Another broker becomes the new controller.
- Partitions led by Broker 1 get new leaders.
- Broker 1 must have disk space freed before it can function again.

**Scenario 3: Simultaneous restart (power outage)**
- All brokers start up and register with the cluster.
- One broker becomes the controller.
- The controller reads metadata and begins assigning leaders.
- If any broker had an unclean shutdown, it needs to recover its log segments (checking CRCs, rebuilding indexes).
- The `__consumer_offsets` topic must also recover. Consumers will not be able to commit or fetch offsets until it is available.
- Since `auto.offset.reset=latest`, consumers that cannot find their committed offset will start from the latest offset, potentially MISSING messages produced during the outage (if producers were buffering). This is a key risk with `latest`.

**Scenario 4: Leader crashes 100ms after acking**
- Since `acks=all`, the message was written to ALL ISR members before the ack was sent.
- With `min.insync.replicas=2`, at least 2 replicas have the message.
- When the leader crashes, the controller elects a new leader from the ISR.
- The new leader has the message (it was in the ISR).
- **No data is lost.** The HW includes this message because all ISR members had it.
- This is the entire point of `acks=all` + `min.insync.replicas=2`.
</details>

---

### Design Q3: Calculate Throughput and Storage

**Difficulty:** Medium

**Scenario:** You need to design a Kafka cluster for the following workload:
- 100,000 messages/second
- Average message size: 1 KB
- Retention: 7 days
- Replication factor: 3
- Compression ratio: 4:1 (lz4)

**Calculate:**
1. Write throughput (MB/s) per broker assuming 3 brokers.
2. Total storage needed.
3. Network bandwidth requirements.

<details>
<summary>Hint</summary>

Remember that replication multiplies network traffic but compression reduces storage and some network traffic.
</details>

<details>
<summary>Expected Answer Points</summary>

**1. Write throughput per broker:**
- Total data rate: 100,000 msgs/s * 1 KB = 100 MB/s (pre-compression).
- With 4:1 compression: 25 MB/s actual disk writes.
- With 3 brokers and even partition distribution: ~8.3 MB/s compressed writes per broker for leader partitions.
- But each broker also receives replication traffic for 2 other brokers' leader partitions: ~16.6 MB/s additional compressed writes.
- Total per broker: ~25 MB/s compressed disk writes. (Each broker writes all data once as leader and twice as follower, in the 3-broker, RF=3 scenario.)

**2. Total storage:**
- Uncompressed daily: 100 MB/s * 86,400 s = 8.64 TB/day.
- Compressed daily: 8.64 / 4 = 2.16 TB/day.
- 7-day retention: 2.16 * 7 = 15.12 TB compressed data.
- With RF=3: 15.12 * 3 = 45.36 TB total across cluster.
- Per broker (3 brokers): ~15.12 TB each.

**3. Network bandwidth:**
- Producer -> Broker: 25 MB/s compressed (incoming to leader).
- Inter-broker replication: Each message is fetched by 2 followers. Total replication traffic: 50 MB/s compressed.
- Consumer -> Broker: Depends on number of consumer groups. For 1 consumer group: 25 MB/s compressed outgoing.
- Total cluster network: ~100 MB/s sustained. Each broker should have at least 1 Gbps NIC (125 MB/s) with headroom; 10 Gbps is recommended.
</details>

---

### Design Q4: Why Not Use Kafka's Approach for a Database?

**Difficulty:** Hard

**Scenario:** Your colleague argues: "Kafka is fast because of sequential I/O and append-only logs. We should redesign our PostgreSQL database to use the same approach."

**Explain why this would not work for a general-purpose database. What trade-offs does Kafka make that are acceptable for a log/streaming system but not for a database?**

<details>
<summary>Hint</summary>

Think about: point lookups by arbitrary fields, updates to existing records, transactions with rollback, strong consistency for reads, indexing on multiple columns.
</details>

<details>
<summary>Expected Answer Points</summary>

Kafka's design makes trade-offs that are fine for a commit log but problematic for a general-purpose database:

1. **No efficient point lookups by arbitrary fields.** Kafka can only efficiently look up by offset (or approximately by timestamp). A database needs to look up by any indexed column (e.g., `WHERE email = 'foo@bar.com'`). This requires B-tree or hash indexes, which cause random I/O.

2. **No in-place updates.** Kafka is append-only. To "update" a record, you append a new version. In a database, updating a row should not require reading the entire table to find the latest version. Databases use B-trees or LSM-trees with compaction strategies optimized for reads.

3. **Read amplification.** To get the "current state" in Kafka, you may need to read the entire compacted log. Databases maintain indexes that give O(log n) or O(1) read access to any record.

4. **Multi-record transactions.** Kafka supports transactions but only for producing to multiple partitions atomically. A database needs ACID transactions across arbitrary operations (read X, update Y, delete Z, all atomically).

5. **Strong read-after-write consistency.** In Kafka, a consumer may not immediately see a message that was just produced (due to HW lag). Databases typically guarantee that a read immediately after a write returns the written value.

6. **Schema and query flexibility.** Databases support SQL, joins, aggregations, subqueries. Kafka stores opaque byte arrays.

That said, some modern databases DO use log-structured merge trees (LSM-trees), like RocksDB, Cassandra, and LevelDB, which share some principles with Kafka (sequential writes, background compaction). But they add indexes, bloom filters, and other structures that Kafka does not need.
</details>

---

### Design Q5: Designing for Exactly-Once Delivery Across a Distributed System

**Difficulty:** Hard

**Scenario:** You have a pipeline: `Source DB -> Kafka -> Processing Service -> Destination DB`. You need exactly-once semantics end-to-end.

**Questions:**
1. What does Kafka provide natively for exactly-once?
2. What are the gaps that Kafka cannot solve alone?
3. How would you design the Processing Service to achieve end-to-end exactly-once?

<details>
<summary>Hint</summary>

Think about idempotent producers, transactional producers, the `read_committed` isolation level, and the "outbox pattern" or idempotent consumers.
</details>

<details>
<summary>Expected Answer Points</summary>

**1. What Kafka provides:**
- **Idempotent producer:** Guarantees no duplicate messages from a single producer session (using `ProducerID` + sequence numbers). Handles retries without duplication.
- **Transactional producer:** Can atomically write to multiple partitions and commit consumer offsets in a single transaction. This gives exactly-once within a Kafka-to-Kafka pipeline (consume-transform-produce).
- **`read_committed` isolation level:** Consumers only see messages from committed transactions.

**2. Gaps Kafka cannot solve alone:**
- **Source DB -> Kafka:** If the Source DB write and Kafka produce are not in the same transaction, you can get duplicates or loss. Kafka cannot participate in a distributed transaction with a relational database.
- **Kafka -> Destination DB:** Similarly, consuming from Kafka and writing to an external DB are two separate operations. If the consumer crashes after writing to the DB but before committing the Kafka offset, it will re-read and re-process the message after restart.

**3. How to design end-to-end exactly-once:**

- **Source DB -> Kafka:** Use the **Change Data Capture (CDC)** pattern (e.g., Debezium). CDC reads the database's transaction log, which is inherently ordered and replayable. The CDC connector tracks its position in the DB log and produces to Kafka idempotently.

- **Processing Service -> Destination DB:** Use one of:
  - **Idempotent writes:** Design the Destination DB writes to be idempotent (e.g., use UPSERT with a unique message ID / Kafka offset as the deduplication key).
  - **Transactional outbox in reverse:** Store the Kafka offset in the Destination DB in the same transaction as the business write. On restart, read the last processed offset from the DB and seek to it.
  - **Kafka Streams with state stores:** If the processing is within Kafka, use Kafka Streams' exactly-once support (`processing.guarantee=exactly_once_v2`), which atomically commits consumer offsets and producer output.
</details>

---

## Scoring Guide

| Section | Questions | Points Each | Total |
|---------|-----------|-------------|-------|
| Conceptual | 15 | 5 | 75 |
| Hands-On | 5 | 10 | 50 |
| Design | 5 | 15 | 75 |
| **Total** | **25** | | **200** |

**Grading scale:**
- 180-200: Expert level -- you deeply understand Kafka internals.
- 140-179: Advanced -- you have a strong grasp with minor gaps.
- 100-139: Intermediate -- solid fundamentals, review the weak areas.
- Below 100: Review EXPLANATION.md and redo the hands-on assignments.

---

**Next Module:** [Module 05 - Advanced Producers](../module-05-advanced-producers/)
