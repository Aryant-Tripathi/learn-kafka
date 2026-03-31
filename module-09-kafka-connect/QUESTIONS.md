# Module 09 - Kafka Connect: Questions

## Conceptual Questions

### Question 1: Connect Architecture
**Explain the difference between a Connector and a Task in Kafka Connect. Why does this separation exist?**

<details>
<summary>Answer</summary>

A **Connector** is the high-level logical component that defines the integration. It:
- Knows how to connect to the external system
- Determines how to partition the work
- Creates task configurations

A **Task** is the actual unit of execution. It:
- Handles a specific subset of the data (e.g., one table, one file, a set of partitions)
- Runs in a thread within a worker process
- Performs the actual read (source) or write (sink) operations

The separation exists for **parallelism and scalability**. A single connector can spawn multiple tasks that run across different workers in distributed mode. For example, a JDBC source connector reading 10 tables can create 10 tasks, each responsible for one table, and these tasks can be distributed across multiple workers for parallel processing.
</details>

---

### Question 2: Standalone vs Distributed Mode
**When would you choose standalone mode over distributed mode? What are the trade-offs?**

<details>
<summary>Answer</summary>

**Choose standalone mode when:**
- Developing or testing connectors locally
- Running a simple, single-machine data pipeline (e.g., collecting logs from one server)
- The data volume is low and fault tolerance is not critical

**Trade-offs:**

| Aspect | Standalone | Distributed |
|--------|-----------|-------------|
| Fault tolerance | None -- single point of failure | Automatic rebalancing |
| Configuration | Local properties files | REST API, stored in Kafka |
| Offset storage | Local file | Kafka topic |
| Scaling | Vertical only | Horizontal (add workers) |
| Management | File-based, manual | REST API, programmatic |
| Setup complexity | Simple | More infrastructure |

In production, distributed mode is almost always the correct choice.
</details>

---

### Question 3: Converters
**What happens if a source connector uses Avro converter but the sink connector uses JSON converter? How do you resolve this?**

<details>
<summary>Answer</summary>

The sink connector will fail with deserialization errors. When the source writes Avro-encoded bytes to the topic, the sink's JSON converter will attempt to parse those bytes as JSON, which will fail.

**Resolution options:**
1. **Match converters:** Configure both source and sink to use the same converter (e.g., both use Avro)
2. **Use Schema Registry:** Both Avro and JSON Schema converters can work with Schema Registry, ensuring compatibility
3. **Intermediate transformation:** Use Kafka Streams or ksqlDB to read from the Avro topic and write to a new JSON topic
4. **ByteArray converter on sink:** Use `ByteArrayConverter` and handle deserialization in a custom SMT (advanced, not recommended)

The best practice is to standardize on a single serialization format (preferably Avro or Protobuf with Schema Registry) across your organization.
</details>

---

### Question 4: Dead Letter Queue
**Explain how the Dead Letter Queue works in Kafka Connect. What information is available for debugging failed records?**

<details>
<summary>Answer</summary>

The DLQ is configured on **sink connectors** using `errors.tolerance=all` and `errors.deadletterqueue.topic.name`. When a record cannot be processed (deserialization error, transformation failure, write failure), instead of failing the task, Connect routes the problematic record to the DLQ topic.

When `errors.deadletterqueue.context.headers.enable=true`, each DLQ record includes headers with debugging information:
- `__connect.errors.topic` -- the original topic
- `__connect.errors.partition` -- the original partition
- `__connect.errors.offset` -- the original offset
- `__connect.errors.connector.name` -- which connector failed
- `__connect.errors.task.id` -- which task failed
- `__connect.errors.stage` -- where in the pipeline the failure occurred (e.g., VALUE_CONVERTER, TRANSFORMATION, SINK)
- `__connect.errors.class.name` -- the exception class
- `__connect.errors.exception.message` -- the error message

The DLQ record's key and value contain the **original raw bytes** from the source topic, allowing you to inspect and reprocess them.
</details>

---

### Question 5: Source Connector Offsets
**How does a source connector track its progress? What happens if a Connect worker crashes after producing records but before committing offsets?**

<details>
<summary>Answer</summary>

Source connectors track progress using **custom offsets** defined by the connector implementation. For example:
- JDBC source: tracks the last seen auto-increment ID and/or timestamp
- File source: tracks the file position (byte offset)
- Debezium: tracks the binlog file and position

Offsets are stored in the `connect-offsets` topic (distributed mode) or a local file (standalone mode).

**Crash scenario (without exactly-once):**
If the worker crashes after producing records to Kafka but before committing offsets, the connector will restart from the last committed offset. This means some records will be **produced again**, resulting in duplicates. This is **at-least-once delivery**.

**With exactly-once semantics (Kafka 3.3+):**
When `exactly.once.source.support=enabled`, Connect uses Kafka transactions to atomically write both the data records and the offset updates. If the worker crashes mid-transaction, the transaction is aborted, and no duplicates are produced. On restart, the connector resumes from the last committed offset with no data loss or duplication.
</details>

---

### Question 6: Debezium vs JDBC Source
**Compare Debezium CDC with the JDBC Source Connector. When would you choose one over the other?**

<details>
<summary>Answer</summary>

| Aspect | JDBC Source | Debezium CDC |
|--------|------------|--------------|
| Mechanism | SQL polling queries | Database transaction log |
| Delete detection | Cannot detect deletes | Captures all deletes |
| Update completeness | May miss rapid intermediate updates | Captures every change |
| Database load | Adds query load | Minimal (reads log) |
| Latency | Poll interval (seconds) | Near real-time (ms) |
| Schema changes | Limited tracking | Full schema evolution |
| Setup complexity | Simple | Requires DB log access config |
| Before/after values | Only current state | Both before and after |

**Choose JDBC Source when:**
- Simple use case with infrequent updates
- Database doesn't support log-based CDC
- You only need current state, not change history
- Quick setup is a priority

**Choose Debezium when:**
- You need to capture every change including deletes
- Low latency is important
- You need the before/after state for each change
- You want minimal impact on database performance
- You are building event-driven architectures or event sourcing patterns
</details>

---

### Question 7: SMT Limitations
**What are the limitations of Single Message Transforms? When should you use Kafka Streams instead?**

<details>
<summary>Answer</summary>

**SMT Limitations:**
- **Single message only:** Cannot join, aggregate, or window across multiple messages
- **No state:** Cannot maintain state between messages
- **Simple transformations:** Designed for field-level operations, not complex business logic
- **No access to other topics:** Cannot look up data from other topics
- **Performance:** Complex chains of SMTs add latency to every record
- **Error handling:** Limited error handling compared to full applications

**Use Kafka Streams instead when you need:**
- Joins between streams or tables (stream-stream, stream-table, table-table)
- Aggregations (count, sum, average)
- Windowed operations (tumbling, hopping, session windows)
- Stateful processing with state stores
- Complex business logic with branching
- Enrichment from multiple sources
- Exactly-once processing with complex transformations

**Rule of thumb:** If the transformation only needs to look at one record at a time and involves simple field manipulation, use SMTs. If it involves multiple records, state, or complex logic, use Kafka Streams.
</details>

---

### Question 8: Distributed Mode Rebalancing
**Explain what happens during a rebalance in distributed mode. What is the difference between eager and incremental cooperative rebalancing?**

<details>
<summary>Answer</summary>

A **rebalance** occurs when the set of workers changes (worker joins, leaves, or crashes) or when a connector/task configuration changes.

**Eager rebalancing (legacy):**
1. All workers stop all their tasks
2. All workers send their current assignments to the leader
3. The leader computes a new assignment
4. Each worker receives its new assignment and starts tasks
5. **Problem:** Complete stop-the-world -- all connectors pause during rebalance

**Incremental cooperative rebalancing (Kafka 2.3+):**
1. Workers report their current assignments
2. The leader identifies which tasks need to move
3. Only affected tasks are revoked from their current workers
4. In the next rebalance round, revoked tasks are assigned to new workers
5. **Benefit:** Unaffected tasks continue running without interruption

The incremental approach significantly reduces downtime during scaling events. In a cluster with 100 tasks, adding a worker might only affect 10-20 tasks instead of stopping all 100.

Enable it with: `connect.protocol=sessioned` (default in newer versions).
</details>

---

## Hands-On Questions

### Question 9: FileStream End-to-End
**Set up a FileStream source connector that reads from `/data/access.log` and writes to a topic called `web-logs`. Then set up a FileStream sink connector that writes from `web-logs` to `/data/output.log`. Verify the end-to-end pipeline works by appending lines to the source file.**

<details>
<summary>Answer</summary>

```bash
# Create the source file
echo "192.168.1.1 - GET /index.html 200" > connect-data/access.log

# Create the source connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "log-file-source",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
      "tasks.max": "1",
      "file": "/data/access.log",
      "topic": "web-logs"
    }
  }'

# Create the sink connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "log-file-sink",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSinkConnector",
      "tasks.max": "1",
      "file": "/data/output.log",
      "topics": "web-logs"
    }
  }'

# Append more lines
echo "192.168.1.2 - POST /api/users 201" >> connect-data/access.log
echo "10.0.0.1 - GET /dashboard 200" >> connect-data/access.log

# Verify output (wait a few seconds)
sleep 5
docker exec kafka-connect cat /data/output.log
```
</details>

---

### Question 10: JDBC Source with SMTs
**Create a JDBC source connector for a `users` table that: (a) uses the `id` column as the message key, (b) masks the `email` field, (c) adds a static field `source=mysql`, and (d) routes to a topic named `prod-users` instead of the default.**

<details>
<summary>Answer</summary>

```bash
# First create the users table
docker exec -i mysql mysql -uroot -prootpassword demo -e "
CREATE TABLE IF NOT EXISTS users (
  id INT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(255),
  email VARCHAR(255),
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.com'), ('Bob', 'bob@example.com');
"

# Create the connector with chained SMTs
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc-users-with-smts",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
      "tasks.max": "1",
      "connection.url": "jdbc:mysql://mysql:3306/demo",
      "connection.user": "root",
      "connection.password": "rootpassword",
      "table.whitelist": "users",
      "mode": "incrementing",
      "incrementing.column.name": "id",
      "topic.prefix": "raw-",
      "poll.interval.ms": "5000",
      "transforms": "createKey,extractKey,maskEmail,addSource,renameTopic",
      "transforms.createKey.type": "org.apache.kafka.connect.transforms.ValueToKey",
      "transforms.createKey.fields": "id",
      "transforms.extractKey.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
      "transforms.extractKey.field": "id",
      "transforms.maskEmail.type": "org.apache.kafka.connect.transforms.MaskField$Value",
      "transforms.maskEmail.fields": "email",
      "transforms.addSource.type": "org.apache.kafka.connect.transforms.InsertField$Value",
      "transforms.addSource.static.field": "source",
      "transforms.addSource.static.value": "mysql",
      "transforms.renameTopic.type": "org.apache.kafka.connect.transforms.RegexRouter",
      "transforms.renameTopic.regex": "raw-(.*)",
      "transforms.renameTopic.replacement": "prod-$1"
    }
  }'

# Verify
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic prod-users \
  --from-beginning \
  --property print.key=true
```
</details>

---

### Question 11: Connector Troubleshooting
**A connector named `my-sink` is showing a FAILED task. Walk through the steps to diagnose and recover the task using the REST API.**

<details>
<summary>Answer</summary>

```bash
# Step 1: Check overall connector status
curl -s http://localhost:8083/connectors/my-sink/status | python3 -m json.tool

# Step 2: Identify the failed task and its error trace
# The status response includes a "trace" field for failed tasks with the stack trace

# Step 3: Check connector configuration for obvious errors
curl -s http://localhost:8083/connectors/my-sink/config | python3 -m json.tool

# Step 4: Check Connect worker logs for detailed errors
docker logs kafka-connect 2>&1 | grep -i "my-sink" | tail -50

# Step 5: If the issue is transient (e.g., target system was temporarily down), restart the task
curl -X POST http://localhost:8083/connectors/my-sink/tasks/0/restart

# Step 6: If the issue is a configuration problem, update the config
curl -X PUT http://localhost:8083/connectors/my-sink/config \
  -H "Content-Type: application/json" \
  -d '{ "corrected": "configuration" }'

# Step 7: If the issue is a bad record, check the DLQ (if configured)
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic my-sink-dlq \
  --from-beginning \
  --property print.headers=true

# Step 8: As a last resort, delete and recreate the connector
curl -X DELETE http://localhost:8083/connectors/my-sink
# Then POST the corrected configuration
```
</details>

---

### Question 12: Dead Letter Queue Setup
**Configure a sink connector with a Dead Letter Queue. Intentionally send a malformed record to the source topic and verify it appears in the DLQ with error headers.**

<details>
<summary>Answer</summary>

```bash
# Create a sink connector with DLQ enabled
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "es-sink-with-dlq",
    "config": {
      "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
      "tasks.max": "1",
      "topics": "dlq-test-topic",
      "connection.url": "http://elasticsearch:9200",
      "schema.ignore": "true",
      "key.ignore": "true",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "false",
      "errors.tolerance": "all",
      "errors.deadletterqueue.topic.name": "dlq-test-errors",
      "errors.deadletterqueue.topic.replication.factor": 1,
      "errors.deadletterqueue.context.headers.enable": true,
      "errors.log.enable": true,
      "errors.log.include.messages": true
    }
  }'

# Send a valid JSON record
docker exec kafka kafka-console-producer \
  --bootstrap-server kafka:29092 \
  --topic dlq-test-topic \
  <<< '{"name":"Alice","age":30}'

# Send a malformed record (not valid JSON for ES indexing)
docker exec kafka kafka-console-producer \
  --bootstrap-server kafka:29092 \
  --topic dlq-test-topic \
  <<< 'this is not valid json'

# Check the DLQ topic for the malformed record
sleep 10
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic dlq-test-errors \
  --from-beginning \
  --property print.headers=true \
  --property print.value=true
```
</details>

---

### Question 13: Monitoring Setup
**Write a shell script that checks the status of all Kafka Connect connectors and alerts if any connector or task is in FAILED state.**

<details>
<summary>Answer</summary>

```bash
#!/bin/bash
# check-connect-health.sh

CONNECT_URL="${1:-http://localhost:8083}"
EXIT_CODE=0

# Check if Connect is reachable
if ! curl -sf "$CONNECT_URL/" > /dev/null 2>&1; then
  echo "CRITICAL: Cannot reach Kafka Connect at $CONNECT_URL"
  exit 2
fi

# Get all connector statuses
RESPONSE=$(curl -sf "$CONNECT_URL/connectors?expand=status")

echo "$RESPONSE" | python3 -c "
import sys, json

data = json.load(sys.stdin)
total = len(data)
healthy = 0
problems = []

for name, info in data.items():
    connector_state = info['status']['connector']['state']
    tasks = info['status'].get('tasks', [])

    failed_tasks = [t for t in tasks if t['state'] == 'FAILED']
    paused_tasks = [t for t in tasks if t['state'] == 'PAUSED']

    if connector_state == 'RUNNING' and not failed_tasks:
        healthy += 1
    else:
        trace = ''
        if failed_tasks:
            trace = failed_tasks[0].get('trace', 'No trace available')[:200]
        problems.append({
            'name': name,
            'connector_state': connector_state,
            'failed_tasks': len(failed_tasks),
            'paused_tasks': len(paused_tasks),
            'trace': trace
        })

print(f'Total connectors: {total}')
print(f'Healthy: {healthy}')
print(f'Problems: {len(problems)}')
print()

for p in problems:
    print(f'  PROBLEM: {p[\"name\"]}')
    print(f'    Connector state: {p[\"connector_state\"]}')
    print(f'    Failed tasks: {p[\"failed_tasks\"]}')
    if p['trace']:
        print(f'    Error: {p[\"trace\"]}')
    print()

sys.exit(1 if problems else 0)
"
EXIT_CODE=$?

exit $EXIT_CODE
```
</details>

---

## Challenge Problems

### Challenge 1: Build a Full CDC Pipeline
**Design and implement a complete CDC pipeline using Debezium that captures changes from a MySQL `products` table, transforms the events (add metadata, mask sensitive fields, route by operation type), and sinks to both Elasticsearch (for search) and a PostgreSQL analytics database. Handle failures gracefully with DLQs.**

<details>
<summary>Hints</summary>

- Use Debezium MySQL connector as the source
- Configure SMTs to add an `_ingested_at` timestamp
- Use `RegexRouter` to clean up Debezium topic names
- Create two sink connectors: one for Elasticsearch, one for JDBC sink to PostgreSQL
- Configure DLQ on both sink connectors
- Consider how Debezium delete events (tombstones) should be handled by each sink
- For Elasticsearch: `behavior.on.null.values=delete` handles deletes
- For JDBC sink: you may need to filter tombstones or use `delete.enabled=true`
</details>

---

### Challenge 2: Custom SMT Development
**The built-in SMTs do not support looking up values from an external source. Design (with pseudocode and class structure) a custom SMT that enriches each record by adding a `region` field based on a lookup of the `country_code` field from a static mapping file. Discuss the limitations of this approach and when you would use Kafka Streams instead.**

<details>
<summary>Hints</summary>

- Implement `Transformation<SourceRecord>` interface
- Override `configure()` to load the mapping file
- Override `apply()` to add the region field
- Consider thread safety (SMTs run in task threads)
- Discuss: What if the mapping changes? What if the lookup needs to be from a database?
- Compare with a KTable join in Kafka Streams for dynamic lookups
- The SMT approach works well for static/slowly-changing lookups but fails for dynamic data
</details>

---

### Challenge 3: Connect Cluster Capacity Planning
**You need to design a Kafka Connect cluster for a company that has: 15 MySQL databases (each with ~20 tables to sync via CDC), 5 PostgreSQL databases (10 tables each via JDBC), and needs to sink all data to both Elasticsearch and S3. Calculate the number of connectors, approximate task count, and recommend the number of Connect workers. Justify your decisions considering fault tolerance, rebalance impact, and resource usage.**

<details>
<summary>Hints</summary>

- Debezium creates one connector per database (not per table), so 15 Debezium connectors
- JDBC source: can use one connector per database with `table.whitelist`, so 5 JDBC connectors
- Sink connectors: group by destination. You might use 1-3 ES sink connectors and 1-3 S3 sink connectors depending on throughput
- Total connectors: ~25-30
- Tasks: Debezium typically runs 1 task per connector. JDBC can run 1 task per table. Sink tasks depend on topic partition count.
- Workers: Rule of thumb is 10-20 tasks per worker (CPU-bound tasks need fewer per worker)
- Fault tolerance: N+1 or N+2 workers so loss of one worker does not overload others
- Consider separate Connect clusters for source vs sink to isolate failure domains
- Account for rebalance storms: too many tasks on too few workers increases rebalance time
</details>
