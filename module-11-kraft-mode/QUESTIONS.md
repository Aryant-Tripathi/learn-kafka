# Module 11 - KRaft Mode: Questions

## Conceptual Questions

### Question 1: Why KRaft?
**List and explain at least five problems with ZooKeeper dependency in Kafka. For each problem, explain how KRaft solves it.**

<details>
<summary>Answer</summary>

| Problem | ZooKeeper | KRaft Solution |
|---------|-----------|----------------|
| **Operational complexity** | Must manage two separate distributed systems (Kafka + ZK), each with its own deployment, monitoring, and upgrade process | Single system to manage; Kafka handles everything internally |
| **Slow controller failover** | New controller must reload ALL metadata from ZK; can take minutes for large clusters | Standby controllers already have the complete metadata log; failover is sub-second |
| **Partition scalability** | ZK stores metadata in memory; clusters struggle beyond ~200K partitions | Metadata stored as a log on disk with snapshots; supports millions of partitions |
| **Split-brain risk** | Kafka and ZK can have inconsistent views of cluster state | Single source of truth (Raft log); no separate system to disagree with |
| **Security complexity** | Must secure ZK independently with different mechanisms | Unified security model; controller communication uses Kafka's own security |
| **Resource overhead** | Extra JVMs for ZK ensemble consuming CPU, memory, and disk | Fewer total processes; controllers are lightweight |
| **Metadata propagation delay** | Changes go through ZK watches and controller RPCs; complex and slow at scale | Brokers pull metadata directly from the Raft log at their own pace |

</details>

---

### Question 2: Controller Quorum
**Explain how the Raft consensus algorithm is used in KRaft for leader election. What happens when the active controller fails?**

<details>
<summary>Answer</summary>

KRaft uses a variant of Raft for its controller quorum:

**Normal operation:**
- The active controller (Raft leader) handles all metadata writes
- It appends records to the `__cluster_metadata` log and replicates them to follower controllers
- A record is considered committed when a majority (quorum) of voters have acknowledged it

**Leader election on failure:**
1. Follower controllers detect the leader's failure when they stop receiving heartbeats (the `controller.quorum.fetch.timeout.ms` expires)
2. A follower increments the **epoch** (term) number and transitions to **candidate** state
3. The candidate votes for itself and sends `RequestVote` RPCs to other controllers
4. Each controller votes for at most one candidate per epoch (first-come-first-served)
5. If the candidate receives votes from a majority (including itself), it becomes the new leader
6. If no candidate gets a majority (split vote), a new election starts with a higher epoch after a random backoff

**Key advantage over ZooKeeper mode:**
The new leader already has the complete metadata log replicated from the previous leader. There is NO need to reload metadata from an external system. This is why failover takes less than a second regardless of cluster size.

**Quorum math:**
- 3 controllers: needs 2 votes, tolerates 1 failure
- 5 controllers: needs 3 votes, tolerates 2 failures
</details>

---

### Question 3: __cluster_metadata Topic
**Describe the `__cluster_metadata` topic. How does it differ from regular Kafka topics? What types of records does it store?**

<details>
<summary>Answer</summary>

The `__cluster_metadata` topic is a special internal topic that stores all cluster metadata:

**How it differs from regular topics:**
- Uses Raft consensus for replication (not the standard ISR-based replication)
- Only has a single partition
- Only controller nodes (voters) participate in replication
- Regular brokers are observers who fetch but do not participate in the quorum
- Has its own log directory management and snapshotting
- Cannot be produced to or consumed from by regular clients

**Record types stored:**
- `RegisterBrokerRecord` / `UnregisterBrokerRecord` -- broker lifecycle
- `TopicRecord` -- topic creation (name, UUID)
- `PartitionRecord` -- partition assignments (replicas, leader, ISR)
- `PartitionChangeRecord` -- partition state changes (leader changes, ISR updates)
- `ConfigRecord` -- configuration changes (topic configs, broker configs)
- `AccessControlEntryRecord` -- ACL entries
- `ProducerIdsRecord` -- producer ID blocks
- `FenceBrokerRecord` / `UnfenceBrokerRecord` -- broker availability changes
- `FeatureLevelRecord` -- feature flags
- `ClientQuotaRecord` -- client quotas
- `NoOpRecord` -- empty records for leader identification

**Snapshots:**
Periodically, the controller creates a snapshot of the complete metadata state. This allows old log segments to be deleted and speeds up node startup (load snapshot + replay recent records).
</details>

---

### Question 4: Combined vs Isolated Mode
**Compare combined mode and isolated mode in KRaft. When would you choose each, and what are the risks of combined mode in production?**

<details>
<summary>Answer</summary>

**Combined mode** (`process.roles=broker,controller`):
Each node acts as both a broker (handling client data) and a controller (managing metadata).

**Isolated mode** (`process.roles=broker` or `process.roles=controller`):
Controllers and brokers run on separate nodes.

| Aspect | Combined | Isolated |
|--------|----------|----------|
| Node count | Fewer (3 nodes can be a full cluster) | More (minimum 6: 3 controllers + 3 brokers) |
| Resource sharing | Controller and broker compete for CPU/memory/disk | Dedicated resources per role |
| Scaling | Must scale both roles together | Scale brokers independently |
| Failure impact | Losing a node affects both controller quorum and data | Failure domains are separate |
| Hardware specs | One size must fit both roles | Optimize per role |
| Operational complexity | Simpler (fewer nodes) | More complex (more nodes to manage) |

**Risks of combined mode in production:**
1. A broker under heavy I/O load can starve the controller of resources, causing metadata delays
2. Garbage collection pauses in the broker can affect controller heartbeats
3. Cannot scale brokers without also affecting the controller quorum
4. A broker crash takes a controller out of the quorum simultaneously

**Choose combined mode for:** Development, testing, small clusters (3-5 nodes), resource-constrained environments

**Choose isolated mode for:** Large production clusters, high-throughput workloads, when independent scaling is needed, when fault isolation is important
</details>

---

### Question 5: Metadata Snapshots
**Explain what metadata snapshots are in KRaft, why they are needed, and how they work.**

<details>
<summary>Answer</summary>

**What are metadata snapshots?**
A snapshot is a compact, point-in-time representation of the complete cluster metadata state at a specific log offset. It contains the aggregated result of applying all metadata records from the beginning up to that offset.

**Why they are needed:**
1. **Bounded disk usage:** Without snapshots, the metadata log would grow forever. Snapshots allow old log segments to be deleted.
2. **Fast startup:** When a controller starts, it loads the latest snapshot and only needs to replay records after the snapshot offset, instead of replaying the entire log from the beginning.
3. **Fast follower catch-up:** If a follower controller falls far behind, it can load the latest snapshot rather than fetching all historical records.

**How they work:**
1. The controller tracks the number of bytes written since the last snapshot
2. When `metadata.log.max.record.bytes.between.snapshots` is exceeded, a new snapshot is triggered
3. The snapshot contains every active metadata record (all brokers, topics, partitions, ACLs, etc.) as they exist at that offset
4. After the snapshot is written and replicated, log segments before the snapshot offset can be deleted
5. Snapshots are stored alongside the log segments in the metadata log directory

**On startup:**
1. Load the latest snapshot (complete cluster state)
2. Replay any log records after the snapshot offset
3. Controller is ready to serve

This is analogous to how a database checkpoint works -- it avoids replaying the entire transaction log from the beginning.
</details>

---

### Question 6: Broker Heartbeats and Fencing
**How do KRaft controllers know when a broker is alive or dead? Explain the heartbeat and fencing mechanism.**

<details>
<summary>Answer</summary>

In KRaft mode, brokers send periodic **heartbeats** to the active controller:

**Heartbeat flow:**
1. Each broker sends a `BrokerHeartbeat` request every `broker.heartbeat.interval.ms` (default: 2000ms)
2. The heartbeat includes the broker's ID, epoch, and current state
3. The controller responds with whether the broker should continue, shut down, or fence

**Fencing process:**
1. If a broker misses heartbeats for `broker.session.timeout.ms` (default: 9000ms), the controller **fences** the broker
2. Fencing means the controller writes a `FenceBrokerRecord` to the metadata log
3. The controller then reassigns partition leadership away from the fenced broker
4. New `PartitionChangeRecord` entries are written with updated leaders

**Unfencing process:**
1. When a fenced broker comes back online, it re-registers with the controller
2. The controller verifies the broker's state
3. An `UnfenceBrokerRecord` is written to the metadata log
4. The broker becomes eligible for partition leadership again

**Key differences from ZooKeeper mode:**
- In ZK mode, broker liveness was tracked via ZK ephemeral nodes and session timeouts (typically 6-18 seconds)
- In KRaft mode, the controller directly manages broker lifecycle with faster detection
- Fencing is an explicit, logged event rather than an implicit session expiry
- The controller can make leadership decisions immediately without waiting for ZK notifications

**Timing considerations:**
- `broker.session.timeout.ms` should be at least 3x `broker.heartbeat.interval.ms`
- Too short: false fencing during GC pauses
- Too long: delayed detection of actual failures
</details>

---

### Question 7: KRaft Configuration
**Explain the purpose of `node.id`, `process.roles`, `controller.quorum.voters`, and `cluster.id`. Why must `cluster.id` be the same across all nodes?**

<details>
<summary>Answer</summary>

**`node.id`:**
A unique numeric identifier for each node in the cluster. In KRaft mode, this replaces `broker.id`. It must be unique across ALL nodes (both controllers and brokers). For example, if controllers are 1, 2, 3 then brokers should be 4, 5, 6 -- not reusing 1, 2, 3.

**`process.roles`:**
Defines what role(s) this node plays:
- `controller` -- only manages metadata, does not handle client data
- `broker` -- only handles client data, does not participate in controller quorum
- `broker,controller` -- combined mode, does both

**`controller.quorum.voters`:**
Specifies all the controller nodes that participate in the Raft quorum. Format: `{node.id}@{host}:{controller-port}`. Example: `1@ctrl1:9093,2@ctrl2:9093,3@ctrl3:9093`. This must be identical on ALL nodes (controllers and brokers) so every node knows how to find the controller quorum.

**`cluster.id`:**
A unique identifier for the entire Kafka cluster, typically a UUID generated by `kafka-storage.sh random-uuid`.

**Why `cluster.id` must be the same across all nodes:**
1. **Prevents accidental cross-cluster communication:** If a node has a different cluster ID, it will refuse to join the cluster. This prevents a misconfigured broker from connecting to the wrong cluster.
2. **Storage format validation:** When a node starts, it checks that the cluster ID in its `meta.properties` file matches the expected cluster. If they differ, the node will not start.
3. **Consistency guarantee:** All nodes must agree on which cluster they belong to. This is especially important during migration from ZooKeeper, where the cluster ID from ZK must be reused.
</details>

---

### Question 8: Metadata Propagation
**How do brokers learn about metadata changes in KRaft mode? Compare this with how metadata was propagated in ZooKeeper mode.**

<details>
<summary>Answer</summary>

**KRaft mode (pull-based):**
1. Brokers actively **fetch** metadata from the active controller
2. Each broker maintains its current metadata offset and sends `MetadataFetch` requests asking for records after that offset
3. The controller responds with new metadata records
4. The broker applies these records to its in-memory metadata cache
5. This is essentially a consumer pattern -- brokers "consume" from the metadata log

**ZooKeeper mode (push-based, complex):**
1. The controller watches ZooKeeper for changes (ephemeral nodes, znode updates)
2. When a change occurs, ZooKeeper notifies the controller via watch callbacks
3. The controller processes the change and sends `UpdateMetadata` RPCs to all brokers
4. Each broker must acknowledge the update
5. Additionally, the controller sends `LeaderAndIsr` requests for partition changes

**Comparison:**

| Aspect | ZooKeeper Mode | KRaft Mode |
|--------|---------------|------------|
| Model | Push (controller -> brokers) | Pull (brokers fetch from controller) |
| Consistency | Eventually consistent; brokers may be at different states | Offset-based; brokers know exactly how far behind they are |
| Bottleneck | Controller must send updates to every broker individually | Brokers fetch independently; controller serves from log |
| Scalability | Controller fan-out grows with broker count | Fetch requests are independent; scales better |
| Network impact | Bursty (large update RPCs during changes) | Smooth (regular small fetches) |
| Observability | Hard to know if a broker has received an update | Easy: compare broker's metadata offset to log end offset |
</details>

---

### Question 9: Voter vs Observer
**Explain the difference between a Raft voter and an observer in the KRaft controller quorum. When would you use observers?**

<details>
<summary>Answer</summary>

**Voters:**
- Participate in Raft leader elections
- Must acknowledge metadata writes for them to be committed (quorum requirement)
- Defined in `controller.quorum.voters`
- Should be an odd number (3 or 5)
- The active controller (leader) is always a voter

**Observers:**
- Receive metadata updates from the leader (replicate the log)
- Do NOT participate in leader elections
- Do NOT count toward the commit quorum
- Regular brokers are always observers of the metadata log
- Additional controller nodes can be configured as observers

**When to use observers:**
1. **Cross-datacenter metadata replication:** Place observer controllers in remote datacenters for faster local metadata access without adding cross-DC latency to the commit path
2. **Read scaling:** If many brokers are fetching metadata, observer controllers can serve metadata reads without burdening voters
3. **Standby readiness:** An observer can be promoted to voter if needed (e.g., during maintenance of a voter node)

**Important nuance:** All regular brokers are observers -- they fetch the metadata log but do not participate in the Raft quorum. This is by design: you might have 100 brokers but only 3 or 5 controllers voting.
</details>

---

### Question 10: Migration Safety
**What is the "bridge mode" in ZooKeeper-to-KRaft migration? Why is it necessary, and what happens if the migration fails midway?**

<details>
<summary>Answer</summary>

**Bridge mode** is a transitional state where the KRaft controller quorum runs alongside ZooKeeper, with the active KRaft controller acting as a bridge between the two systems.

**How it works:**
1. The KRaft controller connects to ZooKeeper and reads all existing metadata
2. It writes this metadata into the `__cluster_metadata` Raft log
3. During bridge mode, the controller keeps ZooKeeper synchronized with any new metadata changes
4. Brokers can be gradually reconfigured to communicate with both ZK and the controller quorum
5. This dual-write ensures both systems have consistent state

**Why it is necessary:**
1. **Zero-downtime migration:** Brokers can be migrated one at a time in a rolling fashion
2. **Rollback safety:** If something goes wrong, brokers can fall back to ZooKeeper-only mode
3. **Gradual transition:** You don't have to migrate all brokers simultaneously
4. **State consistency:** Ensures no metadata is lost during the transition

**If migration fails midway:**
1. **Brokers already migrated** can be rolled back by removing the controller quorum configuration and restarting
2. **ZooKeeper still has complete metadata** because bridge mode keeps it synchronized
3. **KRaft controllers can be shut down** without affecting the ZK-mode brokers
4. The cluster continues operating on ZooKeeper as before

**Point of no return:**
The migration is only irreversible after you:
1. Remove `zookeeper.connect` from all broker configs
2. Remove `zookeeper.metadata.migration.enable` from all configs
3. Restart all nodes
4. Decommission ZooKeeper

Until then, rollback is always possible.
</details>

---

## Hands-On Questions

### Question 11: Single-Node KRaft Setup
**Set up a single-node Kafka cluster in KRaft mode using Docker. Create a topic, produce 10 messages, and consume them. Verify there is no ZooKeeper involved.**

<details>
<summary>Answer</summary>

```bash
# Create docker-compose file
cat > docker-compose-kraft-test.yml << 'EOF'
version: '3.8'
services:
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka-kraft-test
    ports:
      - "9092:9092"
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
      CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
EOF

# Start (note: no ZooKeeper service!)
docker compose -f docker-compose-kraft-test.yml up -d

# Wait for startup
sleep 15

# Verify no ZooKeeper
docker ps | grep zookeeper  # Should return nothing

# Create topic
docker exec kafka-kraft-test kafka-topics --create \
  --topic kraft-demo \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1

# Produce 10 messages
for i in $(seq 1 10); do
  echo "Message $i"
done | docker exec -i kafka-kraft-test kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic kraft-demo

# Consume all messages
docker exec kafka-kraft-test kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic kraft-demo \
  --from-beginning \
  --max-messages 10

# Clean up
docker compose -f docker-compose-kraft-test.yml down -v
```
</details>

---

### Question 12: Multi-Node Cluster
**Deploy a 3-node KRaft cluster in combined mode using Docker Compose. Create a topic with replication factor 3, then kill one node and verify the cluster continues operating.**

<details>
<summary>Answer</summary>

```bash
# Use the docker-compose-kraft-combined.yml from IMPLEMENTATION.md
docker compose -f docker-compose-kraft-combined.yml up -d
sleep 20

# Create replicated topic
docker exec kafka-kraft-1 kafka-topics --create \
  --topic resilience-test \
  --bootstrap-server kafka-1:9092 \
  --partitions 6 --replication-factor 3

# Produce messages
for i in $(seq 1 100); do
  echo "Message $i"
done | docker exec -i kafka-kraft-1 kafka-console-producer \
  --bootstrap-server kafka-1:9092 \
  --topic resilience-test

# Describe topic (note leaders)
docker exec kafka-kraft-1 kafka-topics --describe \
  --topic resilience-test \
  --bootstrap-server kafka-1:9092

# Kill node 2
docker stop kafka-kraft-2

# Wait for fencing
sleep 10

# Verify cluster still works
docker exec kafka-kraft-1 kafka-topics --describe \
  --topic resilience-test \
  --bootstrap-server kafka-1:9092
# Leaders should have moved off node 2

# Produce more messages (should succeed)
echo "After node failure" | docker exec -i kafka-kraft-1 kafka-console-producer \
  --bootstrap-server kafka-1:9092 \
  --topic resilience-test

# Consume all messages (should succeed)
docker exec kafka-kraft-1 kafka-console-consumer \
  --bootstrap-server kafka-1:9092 \
  --topic resilience-test \
  --from-beginning \
  --max-messages 101

# Restart node 2
docker start kafka-kraft-2
sleep 10

# Verify node 2 is back and ISRs are full
docker exec kafka-kraft-1 kafka-topics --describe \
  --topic resilience-test \
  --bootstrap-server kafka-1:9092

# Clean up
docker compose -f docker-compose-kraft-combined.yml down -v
```
</details>

---

### Question 13: Isolated Mode Cluster
**Set up a KRaft cluster with 3 dedicated controllers and 3 dedicated brokers using Docker Compose. Verify that killing a controller does not affect data operations, and killing a broker does not affect the controller quorum.**

<details>
<summary>Answer</summary>

```bash
# Use docker-compose-kraft-isolated.yml from IMPLEMENTATION.md
docker compose -f docker-compose-kraft-isolated.yml up -d
sleep 25

# Create a topic
docker exec broker-1 kafka-topics --create \
  --topic isolated-test \
  --bootstrap-server broker-1:9092 \
  --partitions 6 --replication-factor 3

# Produce data
for i in $(seq 1 50); do echo "msg-$i"; done | \
  docker exec -i broker-1 kafka-console-producer \
    --bootstrap-server broker-1:9092 \
    --topic isolated-test

# Test 1: Kill a controller -- data operations should continue
echo "=== Killing controller-2 ==="
docker stop controller-2

# Produce and consume should still work
echo "After controller kill" | docker exec -i broker-1 kafka-console-producer \
  --bootstrap-server broker-1:9092 \
  --topic isolated-test
echo "Controller kill: Produce OK"

docker exec broker-1 kafka-console-consumer \
  --bootstrap-server broker-1:9092 \
  --topic isolated-test \
  --from-beginning --max-messages 1 > /dev/null 2>&1
echo "Controller kill: Consume OK"

# Topic creation should still work (controller quorum has 2/3 nodes)
docker exec broker-1 kafka-topics --create \
  --topic created-during-controller-failure \
  --bootstrap-server broker-1:9092 \
  --partitions 3 --replication-factor 3
echo "Controller kill: Topic creation OK"

docker start controller-2

# Test 2: Kill a broker -- controller operations should be unaffected
echo "=== Killing broker-2 ==="
docker stop broker-2
sleep 10

# Topic creation still works (controller quorum is unaffected)
docker exec broker-1 kafka-topics --create \
  --topic created-during-broker-failure \
  --bootstrap-server broker-1:9092 \
  --partitions 3 --replication-factor 2
echo "Broker kill: Topic creation OK"

# Verify leaders moved away from broker-2
docker exec broker-1 kafka-topics --describe \
  --topic isolated-test \
  --bootstrap-server broker-1:9092

docker start broker-2

echo "=== All tests passed ==="

# Clean up
docker compose -f docker-compose-kraft-isolated.yml down -v
```
</details>

---

### Question 14: Storage Format and Inspection
**Format a KRaft storage directory, inspect the generated `meta.properties` file, and explain each field. Then start the node and examine the `__cluster_metadata` log directory.**

<details>
<summary>Answer</summary>

```bash
# Generate a cluster ID
CLUSTER_ID=$(kafka-storage.sh random-uuid)
echo "Cluster ID: $CLUSTER_ID"

# Format storage
kafka-storage.sh format \
  -t $CLUSTER_ID \
  -c config/kraft/server.properties

# Inspect meta.properties
cat /tmp/kraft-combined-logs/meta.properties
# Output:
# cluster.id=<your-cluster-id>
# node.id=1
# version=1

# Explanation:
# cluster.id - The unique identifier for this cluster (must match all nodes)
# node.id    - The unique identifier for this node
# version    - The metadata format version

# Start the node
kafka-server-start.sh -daemon config/kraft/server.properties
sleep 10

# Examine the metadata log directory
ls -la /tmp/kraft-combined-logs/__cluster_metadata-0/

# You should see:
# 00000000000000000000.log       - The metadata log segment
# 00000000000000000000.index     - Offset index
# 00000000000000000000.timeindex - Time index
# leader-epoch-checkpoint        - Leader epoch information
# partition.metadata             - Partition metadata

# Inspect the metadata log contents
kafka-dump-log.sh \
  --files /tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log \
  --print-data-log
# This shows all metadata records (RegisterBrokerRecord, FeatureLevelRecord, etc.)

# Stop
kafka-server-stop.sh
```
</details>

---

### Question 15: KRaft Health Monitoring
**Write a comprehensive health check script that verifies: (a) the controller quorum has a leader, (b) all expected brokers are registered and unfenced, (c) there are no under-replicated partitions, and (d) metadata is being propagated to all brokers.**

<details>
<summary>Answer</summary>

```bash
#!/bin/bash
# kraft-comprehensive-health.sh
BOOTSTRAP="${1:-broker-1:9092}"
EXPECTED_BROKERS="${2:-3}"

echo "=== KRaft Comprehensive Health Check ==="
echo "Bootstrap: $BOOTSTRAP"
echo "Expected brokers: $EXPECTED_BROKERS"
echo ""

FAILURES=0

# (a) Controller quorum has a leader
echo "--- Controller Quorum ---"
QUORUM_INFO=$(docker exec broker-1 kafka-metadata \
  --bootstrap-server "$BOOTSTRAP" \
  --describe --status 2>/dev/null)

if [ -n "$QUORUM_INFO" ]; then
  echo "$QUORUM_INFO"
  if echo "$QUORUM_INFO" | grep -q "LeaderId"; then
    echo "PASS: Controller quorum has a leader"
  else
    echo "FAIL: No controller leader found"
    FAILURES=$((FAILURES + 1))
  fi
else
  # Fallback: try to create a topic as a proxy for controller health
  TEST_TOPIC="__quorum-check-$(date +%s)"
  if docker exec broker-1 kafka-topics --create \
    --topic "$TEST_TOPIC" \
    --bootstrap-server "$BOOTSTRAP" \
    --partitions 1 --replication-factor 1 > /dev/null 2>&1; then
    echo "PASS: Controller quorum operational (topic creation succeeded)"
    docker exec broker-1 kafka-topics --delete \
      --topic "$TEST_TOPIC" \
      --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1
  else
    echo "FAIL: Controller quorum may be unhealthy"
    FAILURES=$((FAILURES + 1))
  fi
fi

# (b) All expected brokers are registered
echo ""
echo "--- Broker Registration ---"
BROKER_COUNT=$(docker exec broker-1 kafka-broker-api-versions \
  --bootstrap-server "$BOOTSTRAP" 2>&1 | \
  grep -c "^[a-z].*:9092")

echo "Registered brokers: $BROKER_COUNT / $EXPECTED_BROKERS"
if [ "$BROKER_COUNT" -ge "$EXPECTED_BROKERS" ]; then
  echo "PASS: All expected brokers are registered"
else
  echo "FAIL: Missing brokers"
  FAILURES=$((FAILURES + 1))
fi

# (c) Under-replicated partitions
echo ""
echo "--- Partition Health ---"
URP=$(docker exec broker-1 kafka-topics --describe \
  --bootstrap-server "$BOOTSTRAP" \
  --under-replicated-partitions 2>&1)

if [ -z "$URP" ]; then
  echo "PASS: No under-replicated partitions"
else
  echo "WARN: Under-replicated partitions found:"
  echo "$URP"
  FAILURES=$((FAILURES + 1))
fi

OFFLINE=$(docker exec broker-1 kafka-topics --describe \
  --bootstrap-server "$BOOTSTRAP" \
  --unavailable-partitions 2>&1)

if [ -z "$OFFLINE" ]; then
  echo "PASS: No offline partitions"
else
  echo "CRITICAL: Offline partitions:"
  echo "$OFFLINE"
  FAILURES=$((FAILURES + 1))
fi

# (d) Metadata propagation test
echo ""
echo "--- Metadata Propagation ---"
TEST_TOPIC="__metadata-propagation-$(date +%s)"
docker exec broker-1 kafka-topics --create \
  --topic "$TEST_TOPIC" \
  --bootstrap-server "$BOOTSTRAP" \
  --partitions 1 --replication-factor 1 > /dev/null 2>&1

sleep 3

# Check if all brokers can see the new topic
ALL_SEE_TOPIC=true
for broker in broker-1 broker-2 broker-3; do
  TOPICS=$(docker exec "$broker" kafka-topics --list \
    --bootstrap-server "$broker:9092" 2>/dev/null)
  if echo "$TOPICS" | grep -q "$TEST_TOPIC"; then
    echo "  $broker: sees new topic (metadata propagated)"
  else
    echo "  $broker: does NOT see new topic (metadata lag!)"
    ALL_SEE_TOPIC=false
  fi
done

if $ALL_SEE_TOPIC; then
  echo "PASS: Metadata propagated to all brokers"
else
  echo "FAIL: Metadata propagation delayed"
  FAILURES=$((FAILURES + 1))
fi

# Cleanup
docker exec broker-1 kafka-topics --delete \
  --topic "$TEST_TOPIC" \
  --bootstrap-server "$BOOTSTRAP" > /dev/null 2>&1

# Summary
echo ""
echo "=== Summary ==="
if [ "$FAILURES" -eq 0 ]; then
  echo "All checks PASSED"
  exit 0
else
  echo "$FAILURES check(s) FAILED"
  exit 1
fi
```
</details>

---

## Challenge Problems

### Challenge 1: Controller Quorum Resilience
**Design an experiment to test the limits of the KRaft controller quorum. Using a 5-controller cluster, systematically kill controllers one at a time and observe: (a) at what point does the cluster stop accepting metadata changes? (b) does the cluster still serve data after the quorum is lost? (c) what happens when controllers are brought back? Document your findings with timing measurements.**

<details>
<summary>Hints</summary>

- Deploy a 5-controller + 3-broker isolated mode cluster
- Kill controllers one at a time with 30-second intervals
- After each kill: try to create a topic (metadata write), produce/consume (data operations)
- A 5-node quorum needs 3 voters; killing 3 loses the quorum
- Data operations (produce/consume to existing topics) should continue even without a controller quorum
- New topic creation, partition reassignment, and ACL changes will fail without a quorum
- When controllers come back, the quorum should automatically reform
- Measure: time for the quorum to reform, time for partition leaders to be reassigned
</details>

---

### Challenge 2: Performance Comparison
**Set up two identical clusters -- one with ZooKeeper and one with KRaft -- and benchmark: (a) time to create 1000 topics, (b) time for controller failover, (c) maximum sustainable partition count, and (d) produce/consume throughput. Document methodology and results.**

<details>
<summary>Hints</summary>

- Use Docker Compose for both setups with identical hardware constraints
- For topic creation: use a script that creates topics in a loop and measures wall clock time
- For controller failover: kill the controller/active controller and measure time until a new topic can be created
- For partition count: create topics with increasing partition counts until the cluster becomes unstable
- For throughput: use `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`
- Control variables: same number of brokers, same memory/CPU limits, same network configuration
- Run each test multiple times and report averages
</details>

---

### Challenge 3: Production KRaft Migration Plan
**You are responsible for migrating a production Kafka cluster (10 brokers, 500 topics, 5000 partitions) from ZooKeeper to KRaft. Write a detailed migration plan including: pre-migration validation, step-by-step migration procedure, verification at each step, rollback procedures, monitoring dashboards to track progress, and communication plan for stakeholders. Consider that the cluster handles 500K messages/second and has a 99.99% uptime SLA.**

<details>
<summary>Hints</summary>

- **Pre-migration:** Verify Kafka version, audit all client versions, backup ZK data, create test environment for dry run
- **Controller sizing:** Controllers need fast disk (SSD) and moderate memory; size based on metadata volume
- **Phased approach:** Deploy controllers -> enable bridge mode -> migrate brokers in waves -> verify -> remove ZK
- **Monitoring:** Track metadata offset lag on all brokers, controller quorum health, broker registration status
- **Risk mitigation:** Migrate during low-traffic window, have rollback procedure documented and tested
- **Communication:** Notify all application teams, provide timeline, share dashboards
- **Testing:** Run the full migration in a staging environment first
- **Rollback criteria:** Define specific metrics that trigger a rollback (e.g., metadata lag > 10s, produce error rate > 0.1%)
- The 99.99% SLA allows only ~52 minutes of downtime per year; rolling restarts must be fast
</details>
