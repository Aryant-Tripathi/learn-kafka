# Module 13 - Monitoring & Operations: Questions

## Table of Contents

1. [Conceptual Questions](#conceptual-questions)
2. [Hands-On Exercises](#hands-on-exercises)
3. [Challenge Problems](#challenge-problems)

---

## Conceptual Questions

### Question 1: Under-Replicated Partitions

**Q:** Your monitoring alert fires: Broker 2 shows 15 under-replicated partitions. Broker 1 and Broker 3 show 0. What are the most likely causes, and what steps would you take to diagnose the issue?

<details>
<summary>Answer</summary>

**Most likely causes (for a single broker showing URPs):**

1. **Broker 2 is experiencing disk I/O issues** -- follower replicas hosted on Broker 2 cannot fetch data fast enough from the leaders on other brokers. Check disk latency, disk utilization, and I/O wait.

2. **Broker 2 is overloaded** -- it has too many partitions, too many consumers fetching from it, or its JVM is experiencing long GC pauses. Check request handler idle ratio and GC logs.

3. **Network issue between Broker 2 and other brokers** -- Broker 2 can partially communicate but replication is degraded. Check network latency between brokers.

4. **Broker 2 has insufficient replica fetcher threads** -- the `num.replica.fetchers` setting may be too low for the number of partitions it is replicating.

**Diagnosis steps:**

1. Check if the URPs are for partitions where Broker 2 is the **follower** (most likely) or the **leader**
2. Check `kafka.server:type=ReplicaManager,name=IsrShrinksPerSec` on Broker 2
3. Check disk I/O metrics: `iostat -xz 1` on the broker host
4. Check GC logs for long pauses
5. Check `replica.lag.time.max.ms` -- if replicas are just slightly behind, increasing this value may help (but masks the real problem)
6. Check `kafka-topics.sh --describe --under-replicated-partitions` to see which specific partitions are affected
7. If all URPs involve the same leader broker, the problem may be on that broker (slow disk serving reads to followers)

</details>

---

### Question 2: Request Handler vs Network Handler

**Q:** Explain the difference between the request handler idle ratio and the network handler idle ratio. A broker shows network handler idle at 0.05 (5%) but request handler idle at 0.80 (80%). What does this tell you?

<details>
<summary>Answer</summary>

**Network handler threads** (configured by `num.network.threads`) are responsible for:
- Accepting new TCP connections
- Reading complete requests from the network socket
- Placing parsed requests into the request queue
- Taking responses from the response queue and sending them over the network

**Request handler threads** (configured by `num.io.threads`) are responsible for:
- Picking up requests from the request queue
- Processing the request (reading/writing to log segments on disk)
- Placing the response in the response queue

**In this scenario (network idle=5%, request idle=80%):**

The **network layer is the bottleneck**, not the processing layer. This means:
- The broker is spending most of its time on network I/O (reading requests and sending responses)
- The actual processing of requests (disk I/O) is fast
- Possible causes:
  - Too many client connections (each connection needs network thread time)
  - Very large requests or responses consuming network bandwidth
  - Too few `num.network.threads` relative to the number of connections
  - Network bandwidth saturation

**Fix:** Increase `num.network.threads`, reduce the number of connections (use fewer producers/consumers or enable connection pooling), check NIC bandwidth utilization, or consider enabling compression to reduce bytes transferred.

</details>

---

### Question 3: Consumer Lag Interpretation

**Q:** You observe the following consumer lag pattern over time for a consumer group:

```
Time    Lag
10:00   500
10:05   600
10:10   700
10:15   400
10:20   300
10:25   200
10:30   100
10:35   500
10:40   600
```

What might explain this pattern? How would Burrow evaluate this differently than a simple threshold alert?

<details>
<summary>Answer</summary>

**Pattern analysis:**
- 10:00--10:15: Lag is growing (500 -> 700). The consumer is falling behind, possibly because production rate spiked or consumer processing slowed.
- 10:15--10:30: Lag is decreasing (700 -> 100). The consumer caught up, perhaps because the production spike ended or the consumer processed faster.
- 10:30--10:40: Lag is growing again (100 -> 600). Another spike or a recurring issue.

This pattern suggests **periodic load spikes** -- perhaps batch jobs or scheduled data imports that temporarily overwhelm the consumer.

**Simple threshold alert (e.g., lag > 1000):**
- Would **never fire** because lag never exceeds 1000
- Misses the fact that the consumer is struggling with periodic spikes
- The consumer is not truly "healthy" -- it is oscillating

**Burrow evaluation:**
- Burrow evaluates the **trend** over a sliding window
- During 10:00--10:10 (lag growing with constant rate increase), Burrow would report **WARNING** -- the consumer is falling behind
- During 10:15--10:30 (lag decreasing), Burrow would report **OK** -- the consumer is catching up
- During 10:30--10:40 (lag growing again), Burrow would report **WARNING** again
- If the consumer committed offsets stopped advancing entirely while production continued, Burrow would report **ERROR** -- the consumer has stopped

Burrow is superior because it detects **behavioral issues** rather than just absolute values.

</details>

---

### Question 4: JVM Heap Sizing

**Q:** A new team member configures their Kafka broker with a 28 GB JVM heap on a 32 GB machine, reasoning that "more heap = better performance." Explain why this is wrong and what the correct approach is.

<details>
<summary>Answer</summary>

**Why this is wrong:**

Kafka's performance model relies heavily on the **OS page cache**, not the JVM heap. Here is what happens with a 28 GB heap on a 32 GB machine:

1. **Only 4 GB left for OS page cache** -- Kafka uses `mmap` and the page cache to serve reads. With only 4 GB of page cache, most consumer reads will result in **disk reads** instead of cache hits. This dramatically increases read latency.

2. **Long GC pauses** -- A 28 GB heap means the garbage collector has 28 GB of memory to scan and compact. With G1GC, this can cause stop-the-world pauses of **several seconds**, during which the broker cannot process any requests. Clients will experience timeouts.

3. **GC pauses affect replication** -- When the broker pauses for GC, it cannot respond to follower fetch requests. If the pause exceeds `replica.lag.time.max.ms` (default 30s), replicas will fall out of the ISR. Extreme cases can trigger controller failover.

**Correct approach:**

- **Heap: 6--8 GB** (enough for the broker's internal data structures, request buffers, and metadata)
- **Remaining ~24 GB for page cache** -- this allows Kafka to serve recent data from memory without touching disk
- Use **G1GC** with a max pause target of 20ms
- A rough guide: Kafka rarely benefits from more than 8 GB heap, even for very large clusters

```
32 GB Machine:
├── JVM Heap: 6 GB (Kafka internal state)
├── JVM Non-Heap: ~1 GB (metaspace, thread stacks, etc.)
└── OS Page Cache: ~25 GB (hot partition data served from RAM)
```

</details>

---

### Question 5: ISR Shrink/Expand Pattern

**Q:** You notice that the ISR shrink rate and ISR expand rate on Broker 1 are both consistently around 5/sec (meaning 5 replicas leaving ISR and 5 re-entering every second). Under-replicated partitions fluctuates between 0 and 3. What is happening, and what should you investigate?

<details>
<summary>Answer</summary>

**What is happening:** This is **ISR flapping** -- replicas are rapidly leaving and rejoining the ISR. This means followers are intermittently falling behind and then catching back up, in a continuous cycle.

**Why this is bad:**
- Each ISR change requires a metadata update (to ZooKeeper or the KRaft controller)
- High ISR change rates put load on the metadata layer
- Brief periods of under-replication create windows of potential data loss
- Indicates an underlying instability that could worsen

**What to investigate:**

1. **GC pauses on the follower broker** -- Short, frequent GC pauses cause the follower to stop fetching, fall behind, get removed from ISR, then catch up after the pause. Check GC logs.

2. **Disk I/O spikes** -- If the disk serving the replica has intermittent spikes (perhaps due to log compaction or another process), the replica fetch slows down. Check `iostat` for I/O spikes.

3. **Network micro-bursts** -- Brief network congestion or packet loss between brokers. Check network interface stats for errors and retransmissions.

4. **`replica.lag.time.max.ms` too aggressive** -- If set too low (e.g., 5 seconds), normal variance in replication speed can cause ISR changes. Consider increasing to 15--30 seconds if the flapping is borderline.

5. **Log flush activity** -- If `log.flush.interval.messages` is set too low, frequent fsync calls can cause I/O stalls. Check log flush latency metrics.

6. **Mixed workload on the broker host** -- Other processes consuming CPU, disk, or network on the same machine.

**Action:** Start with GC logs, then disk I/O, then network. If all look clean, increase `replica.lag.time.max.ms` cautiously.

</details>

---

### Question 6: Monitoring Tool Selection

**Q:** Compare and contrast three approaches to monitoring consumer lag: (a) JMX metrics from the consumer client, (b) `kafka-consumer-groups.sh` command, and (c) Burrow. When would you use each?

<details>
<summary>Answer</summary>

**(a) JMX Metrics from Consumer Client (`records-lag`, `records-lag-max`)**

- **Pros:** Real-time, per-consumer instance, available in the same monitoring pipeline as application metrics
- **Cons:** Only available when the consumer is running; if the consumer crashes, the metric disappears; lag is per-consumer (not per-group); need to aggregate across consumer instances
- **Use when:** You want application-level monitoring integrated into your existing APM tool (Datadog, New Relic, etc.)

**(b) `kafka-consumer-groups.sh`**

- **Pros:** Works without any setup; shows lag even when consumers are not running; shows per-partition detail; shows consumer-to-partition assignments
- **Cons:** Point-in-time snapshot (no trending); requires manual execution or scripting; no alerting built in; can be slow on clusters with many consumer groups
- **Use when:** Debugging a specific consumer issue interactively; quick ad-hoc checks; scripted as a basic monitoring solution for small clusters

**(c) Burrow**

- **Pros:** Dedicated consumer lag monitoring; evaluates lag **trends** (not just absolute value); works even when consumers are down; provides OK/WARNING/ERROR/STOP status; integrates with alerting systems via HTTP APIs
- **Cons:** Additional infrastructure to deploy and maintain; one more component in the monitoring stack; learning curve for Burrow's evaluation logic
- **Use when:** Production environments where accurate consumer health assessment is critical; when simple threshold alerts produce too many false positives; when you need trend-based evaluation

**Recommendation for production:** Use all three. Burrow for primary consumer lag monitoring and alerting. JMX metrics for real-time dashboards. `kafka-consumer-groups.sh` for interactive troubleshooting.

</details>

---

### Question 7: OS Tuning Rationale

**Q:** Explain why `vm.swappiness=1` (not 0) is recommended for Kafka brokers. What is the risk of setting it to 0?

<details>
<summary>Answer</summary>

**vm.swappiness** controls the kernel's tendency to swap memory pages to disk versus dropping cached pages:
- `vm.swappiness=100`: Aggressively swap application memory
- `vm.swappiness=60`: Default on most Linux distributions
- `vm.swappiness=1`: Almost never swap, but do so in extreme cases
- `vm.swappiness=0`: Never swap until absolutely unavoidable (behavior varies by kernel version)

**Why `1` and not `0`:**

With `vm.swappiness=0` on some Linux kernel versions (pre-3.5), the kernel will **never** swap until the system is critically low on memory. At that point, the OOM killer activates and may **kill the Kafka broker process** entirely. This is worse than swapping because:
- A killed broker causes immediate partition leadership failover for all its partitions
- All in-flight producer requests fail
- All consumers connected to this broker are disrupted
- Recovery requires a full broker restart and data catch-up

With `vm.swappiness=1`, the kernel has a slight willingness to swap in extreme cases. This means that instead of killing the Kafka process when memory is exhausted, the kernel will swap a small amount, giving the operator time to respond. Yes, performance will degrade during swapping, but the broker remains alive.

**On newer kernels (3.5+):** `vm.swappiness=0` means "do not swap unless to avoid OOM," which is safer than older behavior. However, `vm.swappiness=1` is still recommended as a safe default across all kernel versions.

**Key insight:** Swapping is terrible for Kafka performance, but being OOM-killed is worse. `vm.swappiness=1` prevents swapping under normal conditions while providing a safety net.

</details>

---

### Question 8: Capacity Planning Scenario

**Q:** Your Kafka cluster receives 200 GB/day of data across all topics. Retention is 14 days. Replication factor is 3. Compression ratio is 0.4 (60% compression). You have 4 brokers. How much disk does each broker need? What about network bandwidth during peak (assume peak is 3x average)?

<details>
<summary>Answer</summary>

**Disk calculation:**

```
Total raw data = 200 GB/day
After compression = 200 * 0.4 = 80 GB/day
With retention = 80 * 14 = 1,120 GB
With replication = 1,120 * 3 = 3,360 GB total across cluster
Per broker = 3,360 / 4 = 840 GB
With 30% headroom = 840 * 1.3 = 1,092 GB per broker
```

Each broker needs approximately **1.1 TB** of disk.

**Network calculation:**

Average incoming data rate:
```
200 GB/day = 200 * 1024 / 86400 = 2.37 MB/s (uncompressed)
Compressed = 2.37 * 0.4 = 0.95 MB/s incoming
```

Per broker average:
```
Incoming (from producers): 0.95 / 4 = 0.24 MB/s per broker
Replication (receive): 0.24 * 2 = 0.47 MB/s (each broker replicates from 2 others on average)
Replication (send): 0.47 MB/s (sending replicas to other brokers)
```

Assume 3 consumer groups reading all data:
```
Consumer outbound: 0.24 * 3 = 0.71 MB/s per broker
```

Total per broker (average): `0.24 + 0.47 + 0.47 + 0.71 = 1.89 MB/s`

Peak (3x): `1.89 * 3 = 5.67 MB/s` per broker

This is very low -- a 1 Gbps NIC (125 MB/s) would be more than sufficient. However, if data volume grows 10x, peak would be 56.7 MB/s per broker, still within 1 Gbps capacity.

**Note:** Real-world peak factors can be much higher than 3x. Always plan for the worst-case scenario you can reasonably anticipate.

</details>

---

### Question 9: Performance Tuning Trade-offs

**Q:** A producer is configured with `batch.size=16384`, `linger.ms=0`, `compression.type=none`, `acks=all`. The team wants to improve throughput. List three changes you would make, explaining the trade-off of each.

<details>
<summary>Answer</summary>

**Change 1: Increase `linger.ms` from 0 to 20--50ms**

- **Effect:** The producer will wait up to 20--50ms before sending a batch, allowing more records to accumulate per batch. This reduces the number of requests sent to the broker.
- **Trade-off:** Increases end-to-end latency by up to `linger.ms` milliseconds. A record produced at t=0 may not be sent until t=50ms.
- **Throughput gain:** Significant. Larger batches mean fewer network round trips, better compression ratios, and less overhead per record.

**Change 2: Increase `batch.size` from 16384 (16KB) to 65536--131072 (64--128KB)**

- **Effect:** Allows larger batches to accumulate before sending. Works hand-in-hand with `linger.ms`.
- **Trade-off:** Increases memory usage per partition (each partition has its own batch buffer). With 100 partitions at 128KB each, that is 12.8 MB of batch buffers.
- **Throughput gain:** Moderate to significant, especially when combined with `linger.ms > 0`.

**Change 3: Enable compression (`compression.type=lz4`)**

- **Effect:** Records are compressed in the batch before sending to the broker. This reduces network bandwidth and broker disk usage.
- **Trade-off:** Adds CPU overhead on the producer (compression) and consumer (decompression). LZ4 is the best trade-off between speed and ratio. ZSTD provides better compression but uses more CPU.
- **Throughput gain:** Often the single biggest throughput improvement because network bandwidth is frequently the bottleneck. 2--5x reduction in bytes transferred.

**Bonus -- Change 4: Change `acks` from `all` to `1`**

- **Effect:** The broker responds immediately after the leader writes the record, without waiting for follower replication.
- **Trade-off:** Risk of data loss if the leader fails before followers replicate. This is a durability vs. latency trade-off.
- **Throughput gain:** Reduces produce latency by removing the replication wait time, which can be substantial.

**Recommended combined configuration for throughput:**
```properties
batch.size=131072
linger.ms=50
compression.type=lz4
acks=all          # Keep for durability; the other changes provide enough throughput gain
```

</details>

---

### Question 10: Rolling Restart Safety

**Q:** During a rolling restart of a 3-broker cluster, Broker 2 is shut down for an upgrade. While Broker 2 is down, Broker 3 experiences an unexpected crash. What happens to data availability and durability? Assume all topics have `replication.factor=3` and `min.insync.replicas=2`.

<details>
<summary>Answer</summary>

**Situation:**
- 3 brokers, 2 are down (Broker 2 intentionally, Broker 3 crash)
- Only Broker 1 remains
- Topics: RF=3, min.insync.replicas=2

**What happens:**

1. **Partitions led by Broker 1:**
   - Broker 1 is the leader, but both followers (Broker 2 and 3) are down
   - ISR shrinks to just Broker 1 (ISR size = 1)
   - Since `min.insync.replicas=2` and ISR size is 1, **producers with `acks=all` will get `NotEnoughReplicasException`** -- they cannot write
   - Producers with `acks=1` CAN still write (only the leader needs to acknowledge)
   - Consumers CAN still read from Broker 1

2. **Partitions led by Broker 2 (down for upgrade):**
   - Broker 2 was shut down gracefully, so leadership was already transferred
   - If leadership was on Broker 1, same situation as above
   - If leadership was on Broker 3 (now crashed), the partition has **no leader**
   - The controller (if on Broker 1) will try to elect a new leader from the ISR
   - Since only Broker 1 might be in the ISR, it can become leader
   - But with ISR size = 1, `acks=all` producers still fail

3. **Partitions led by Broker 3 (crashed):**
   - Leadership must be transferred. Controller elects Broker 1 as new leader (if it was in the ISR)
   - Same `min.insync.replicas` issue as above

**Summary:**
- **Reads:** Available for partitions where Broker 1 is in the ISR and can be elected leader
- **Writes with acks=all:** **UNAVAILABLE** for all partitions (min.insync.replicas=2 cannot be met)
- **Writes with acks=1:** Available for partitions where Broker 1 is leader
- **Data durability:** Data that was replicated to all 3 brokers before failures is safe (on Broker 1's disk). Any data written with acks=1 to only Broker 1 is at risk if Broker 1 also fails.

**Lesson:** During rolling restarts, ensure the cluster can tolerate one additional unexpected failure. With RF=3 and min.insync.replicas=2, you can only have **one** broker down at a time. Consider RF=3, min.insync.replicas=2, and performing rolling restarts during low-traffic periods.

</details>

---

## Hands-On Exercises

### Exercise 1: Set Up JMX Monitoring

**Objective:** Enable JMX on a Kafka broker and query metrics using the JMX Exporter.

**Steps:**

1. Modify the docker-compose file to add JMX environment variables to the Kafka broker:
   ```yaml
   environment:
     KAFKA_JMX_PORT: 9999
     KAFKA_JMX_HOSTNAME: kafka
   ```

2. Add the JMX Exporter Java agent (download the JAR and create a config file)

3. Verify metrics are accessible:
   ```bash
   curl http://localhost:7071/metrics | grep kafka_server
   ```

4. Find the following specific metrics and record their values:
   - Under-replicated partitions
   - Active controller count
   - Messages in per second
   - Partition count

**Expected output:** You should see Prometheus-formatted metrics with values.

---

### Exercise 2: Monitor Consumer Lag

**Objective:** Create a producer and consumer, then monitor lag as the consumer falls behind.

**Steps:**

1. Create a topic with 3 partitions:
   ```bash
   kafka-topics.sh --bootstrap-server localhost:9092 \
     --create --topic lag-test --partitions 3 --replication-factor 1
   ```

2. Start a producer that sends 100 messages/second:
   ```bash
   kafka-producer-perf-test.sh --topic lag-test \
     --num-records 100000 --record-size 1000 \
     --throughput 100 --producer-props bootstrap.servers=localhost:9092
   ```

3. Start a consumer that processes slowly (using a consumer group):
   ```bash
   kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic lag-test --group slow-consumer
   ```

4. While both are running, check lag:
   ```bash
   kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --describe --group slow-consumer
   ```

5. Stop the consumer and watch lag grow:
   ```bash
   # Run the describe command every 10 seconds
   watch -n 10 "kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --describe --group slow-consumer"
   ```

6. Document the lag values and explain what you observe.

---

### Exercise 3: Prometheus Alert Rules

**Objective:** Write Prometheus alert rules for three critical Kafka conditions.

**Task:** Create a file `kafka-alerts.yml` with alert rules for:

1. Under-replicated partitions > 0 for more than 5 minutes (critical)
2. Consumer lag > 5000 for more than 10 minutes (warning)
3. Request handler idle ratio < 0.2 for more than 3 minutes (warning)

Each alert should include:
- A descriptive `summary` annotation
- A detailed `description` annotation with the template variable `{{ $value }}`
- Appropriate severity labels

**Verification:** Load the rules into Prometheus and trigger a test alert.

---

### Exercise 4: Grafana Dashboard Creation

**Objective:** Build a Grafana dashboard with four essential Kafka panels.

**Steps:**

1. Set up Grafana with Prometheus as a data source
2. Create a dashboard named "Kafka Cluster Overview"
3. Add the following panels:
   - **Stat panel:** Under-replicated partitions (red if > 0)
   - **Time series panel:** Messages in per second by topic
   - **Gauge panel:** Request handler idle ratio (green > 0.3, red < 0.1)
   - **Time series panel:** Produce request p99 latency

4. Set the dashboard auto-refresh to 15 seconds
5. Export the dashboard JSON for version control

---

### Exercise 5: Operational Dry Run

**Objective:** Practice a rolling restart procedure on a 3-broker cluster.

**Steps:**

1. Verify cluster health:
   ```bash
   kafka-topics.sh --bootstrap-server localhost:9092 \
     --describe --under-replicated-partitions
   ```

2. Create a test topic with RF=3:
   ```bash
   kafka-topics.sh --bootstrap-server localhost:9092 \
     --create --topic rolling-restart-test \
     --partitions 6 --replication-factor 3
   ```

3. Start a producer sending continuous data

4. Start a consumer consuming the data

5. Stop Broker 1 (graceful shutdown via docker-compose):
   ```bash
   docker-compose stop kafka-1
   ```

6. Verify:
   - Producer continues producing (to other brokers)
   - Consumer continues consuming (from other brokers)
   - Check under-replicated partitions

7. Restart Broker 1:
   ```bash
   docker-compose start kafka-1
   ```

8. Wait for ISR catch-up and verify URPs return to 0

9. Repeat for Broker 2 and Broker 3

10. Verify no messages were lost (compare produced count vs. consumed count)

---

## Challenge Problems

### Challenge 1: Design a Monitoring Architecture

**Scenario:** You are designing the monitoring architecture for a Kafka cluster with:
- 12 brokers across 3 availability zones
- 500 topics
- 5,000 partitions total
- 50 consumer groups
- 99.99% availability SLA

**Requirements:**
1. Real-time dashboards for operations team
2. Alerting with escalation (warning -> critical -> page)
3. Consumer lag monitoring with trend analysis
4. Historical metrics for capacity planning (90-day retention)
5. The monitoring system itself must be highly available

**Tasks:**
1. Draw an architecture diagram (use Mermaid or similar) showing all components
2. Specify which tools you would use for each function
3. Define the top 10 alerts with severity levels and thresholds
4. Explain how you would make the monitoring stack itself fault-tolerant
5. Estimate the storage requirements for Prometheus (hint: calculate based on metric count, scrape interval, and retention)

---

### Challenge 2: Troubleshooting Scenario

**Scenario:** At 2:00 AM, the following alerts fire simultaneously:

```
CRITICAL: KafkaUnderReplicatedPartitions - Broker 3 has 45 URPs
WARNING:  KafkaRequestHandlerIdleLow - Broker 3 idle ratio: 0.05
WARNING:  KafkaProduceLatencyHigh - Broker 3 p99: 2500ms
WARNING:  KafkaConsumerLagHigh - Group "payments-processor" lag: 50,000
INFO:     KafkaISRShrinking - Broker 3 ISR shrink rate: 12/sec
```

Meanwhile, Brokers 1 and 2 appear healthy.

**Tasks:**
1. Analyze the alerts and determine the most likely root cause
2. Describe your triage steps in order of priority (what would you check first, second, third?)
3. What is the immediate mitigation you would apply while investigating?
4. What is the most likely root cause? (Consider: disk failure, network issue, GC storm, runaway producer, configuration change)
5. How would you prevent this from happening again?

<details>
<summary>Hint</summary>

All alerts originate from Broker 3. The request handler idle ratio of 0.05 means the broker is spending 95% of its time processing requests. Combined with 45 URPs and ISR shrinking, the broker is overloaded. The produce latency spike of 2500ms confirms the broker cannot keep up.

Most likely root cause: **Disk I/O degradation on Broker 3** (failing disk, RAID rebuild, another process writing heavily) or **GC storm** (check GC logs first -- it is the fastest diagnostic step).

</details>

---

### Challenge 3: Capacity Planning Exercise

**Scenario:** Your company is planning a Kafka-based event platform with the following projections:

| Metric | Current (Month 1) | Month 6 | Month 12 |
|--------|-------------------|---------|----------|
| Events/day | 50 million | 200 million | 1 billion |
| Avg event size | 500 bytes | 500 bytes | 500 bytes |
| Topics | 20 | 50 | 100 |
| Consumer groups | 5 | 15 | 30 |
| Retention | 7 days | 14 days | 30 days |
| Replication factor | 3 | 3 | 3 |
| SLA (availability) | 99.9% | 99.95% | 99.99% |

**Tasks:**

1. Calculate the required cluster size (number of brokers) for each milestone, considering:
   - Disk capacity (assume 2 TB per broker, compression ratio 0.4)
   - Network bandwidth (assume 10 Gbps NIC per broker, peak = 4x average)
   - Partition count (assume 10 partitions per topic, max 4000 per broker)
   - Leave 40% headroom for each resource

2. Calculate the total disk storage needed at each milestone

3. Determine the network bandwidth per broker at peak for Month 12

4. Recommend when you would need to scale from 3 AZs to a multi-region deployment

5. Create a timeline showing when each scaling action should happen (order the hardware/VMs ahead of when they are needed)
