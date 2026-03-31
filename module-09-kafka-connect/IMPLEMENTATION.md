# Module 09 - Kafka Connect: Implementation Guide

## Table of Contents

1. [Docker Setup for Kafka Connect](#docker-setup-for-kafka-connect)
2. [FileStream Source Connector Example](#filestream-source-connector-example)
3. [JDBC Source Connector Example](#jdbc-source-connector-example)
4. [Elasticsearch Sink Connector Example](#elasticsearch-sink-connector-example)
5. [Configuring SMTs](#configuring-smts)
6. [REST API Commands Reference](#rest-api-commands-reference)
7. [Monitoring Kafka Connect](#monitoring-kafka-connect)

---

## Docker Setup for Kafka Connect

### Architecture Overview

```mermaid
graph TB
    subgraph "Docker Compose Stack"
        ZK[ZooKeeper<br/>:2181]
        K[Kafka Broker<br/>:9092]
        KC[Kafka Connect<br/>:8083]
        MySQL[(MySQL<br/>:3306)]
        ES[(Elasticsearch<br/>:9200)]

        ZK --> K
        K --> KC
        MySQL -.->|Source| KC
        KC -.->|Sink| ES
    end

    REST[REST API Client<br/>curl] --> KC

    style KC fill:#4CAF50,color:#fff
    style K fill:#2196F3,color:#fff
```

### docker-compose.yml for Kafka Connect

Create a `docker-compose-connect.yml` in the project root or within this module:

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    hostname: zookeeper
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka
    container_name: kafka
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

  kafka-connect:
    image: confluentinc/cp-kafka-connect:7.5.0
    hostname: kafka-connect
    container_name: kafka-connect
    depends_on:
      - kafka
    ports:
      - "8083:8083"
    environment:
      CONNECT_BOOTSTRAP_SERVERS: kafka:29092
      CONNECT_REST_ADVERTISED_HOST_NAME: kafka-connect
      CONNECT_REST_PORT: 8083
      CONNECT_GROUP_ID: connect-cluster
      CONNECT_CONFIG_STORAGE_TOPIC: connect-configs
      CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_OFFSET_STORAGE_TOPIC: connect-offsets
      CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_STATUS_STORAGE_TOPIC: connect-status
      CONNECT_STATUS_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_PLUGIN_PATH: /usr/share/java,/usr/share/confluent-hub-components
    volumes:
      - ./connect-data:/data
    command:
      - bash
      - -c
      - |
        echo "Installing connectors..."
        confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4
        confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:14.0.12
        confluent-hub install --no-prompt debezium/debezium-connector-mysql:2.4.0
        echo "Starting Kafka Connect..."
        /etc/confluent/docker/run

  mysql:
    image: mysql:8.0
    hostname: mysql
    container_name: mysql
    ports:
      - "3306:3306"
    environment:
      MYSQL_ROOT_PASSWORD: rootpassword
      MYSQL_DATABASE: demo
    volumes:
      - ./mysql-init:/docker-entrypoint-initdb.d

  elasticsearch:
    image: docker.elastic.co/elasticsearch/elasticsearch:8.11.0
    hostname: elasticsearch
    container_name: elasticsearch
    ports:
      - "9200:9200"
    environment:
      discovery.type: single-node
      xpack.security.enabled: "false"
      ES_JAVA_OPTS: "-Xms512m -Xmx512m"
```

### Starting the Stack

```bash
# Create required directories
mkdir -p connect-data mysql-init

# Start all services
docker compose -f docker-compose-connect.yml up -d

# Wait for Kafka Connect to be ready (may take 1-2 minutes for plugin install)
echo "Waiting for Kafka Connect to start..."
while ! curl -s http://localhost:8083/ > /dev/null 2>&1; do
  sleep 5
  echo "Still waiting..."
done
echo "Kafka Connect is ready!"

# Verify installed plugins
curl -s http://localhost:8083/connector-plugins | python3 -m json.tool
```

---

## FileStream Source Connector Example

The FileStream connector is bundled with Kafka and is the simplest way to learn Kafka Connect.

### Step-by-Step Setup

```mermaid
graph LR
    F["/data/test-input.txt"] -->|FileStream Source| KC[Kafka Connect]
    KC -->|produce| KT[Topic: file-topic]
    KT -->|console consumer| Console[Terminal Output]

    style KC fill:#4CAF50,color:#fff
    style KT fill:#2196F3,color:#fff
```

#### Step 1: Create the Input File

```bash
# Create a test file inside the connect container's mounted volume
echo "Hello Kafka Connect" > connect-data/test-input.txt
echo "This is line two" >> connect-data/test-input.txt
echo "And line three" >> connect-data/test-input.txt
```

#### Step 2: Create the FileStream Source Connector

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "file-source-connector",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
      "tasks.max": "1",
      "file": "/data/test-input.txt",
      "topic": "file-topic"
    }
  }'
```

#### Step 3: Verify the Connector Status

```bash
# Check connector status
curl -s http://localhost:8083/connectors/file-source-connector/status | python3 -m json.tool
```

Expected output:
```json
{
  "name": "file-source-connector",
  "connector": {
    "state": "RUNNING",
    "worker_id": "kafka-connect:8083"
  },
  "tasks": [
    {
      "id": 0,
      "state": "RUNNING",
      "worker_id": "kafka-connect:8083"
    }
  ],
  "type": "source"
}
```

#### Step 4: Consume the Messages

```bash
# Use kafka-console-consumer to read from the topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic file-topic \
  --from-beginning
```

#### Step 5: Append More Data (Live Streaming)

```bash
# Append new lines - they will be picked up automatically
echo "New line appended!" >> connect-data/test-input.txt
echo "Another new line!" >> connect-data/test-input.txt
```

#### Step 6: Clean Up

```bash
# Delete the connector
curl -X DELETE http://localhost:8083/connectors/file-source-connector
```

---

## JDBC Source Connector Example

### Prerequisites: Set Up MySQL with Sample Data

Create the initialization script:

```bash
cat > mysql-init/init.sql << 'EOF'
CREATE TABLE IF NOT EXISTS orders (
    id INT AUTO_INCREMENT PRIMARY KEY,
    customer_name VARCHAR(255) NOT NULL,
    product VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO orders (customer_name, product, quantity, price) VALUES
('Alice', 'Laptop', 1, 999.99),
('Bob', 'Mouse', 2, 29.99),
('Charlie', 'Keyboard', 1, 79.99),
('Diana', 'Monitor', 1, 349.99),
('Eve', 'Headphones', 3, 59.99);
EOF
```

If MySQL is already running, you can also exec into it:

```bash
docker exec -i mysql mysql -uroot -prootpassword demo < mysql-init/init.sql
```

### JDBC Source Connector Data Flow

```mermaid
graph LR
    subgraph "MySQL"
        OT[orders table]
    end

    subgraph "Kafka Connect"
        JDBC[JDBC Source<br/>Connector]
        OT -->|poll every 5s| JDBC
    end

    subgraph "Kafka"
        KT[mysql-orders<br/>topic]
        JDBC -->|produce| KT
    end

    style JDBC fill:#4CAF50,color:#fff
    style KT fill:#2196F3,color:#fff
    style OT fill:#FF9800,color:#fff
```

### Step 1: Create the JDBC Source Connector

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc-source-orders",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
      "tasks.max": "1",
      "connection.url": "jdbc:mysql://mysql:3306/demo",
      "connection.user": "root",
      "connection.password": "rootpassword",
      "table.whitelist": "orders",
      "mode": "timestamp+incrementing",
      "incrementing.column.name": "id",
      "timestamp.column.name": "updated_at",
      "topic.prefix": "mysql-",
      "poll.interval.ms": "5000",
      "transforms": "createKey,extractId",
      "transforms.createKey.type": "org.apache.kafka.connect.transforms.ValueToKey",
      "transforms.createKey.fields": "id",
      "transforms.extractId.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
      "transforms.extractId.field": "id"
    }
  }'
```

### Step 2: Verify and Consume

```bash
# Check status
curl -s http://localhost:8083/connectors/jdbc-source-orders/status | python3 -m json.tool

# Consume messages
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic mysql-orders \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "
```

### Step 3: Insert New Data and Watch It Flow

```bash
# Insert a new order in MySQL
docker exec -i mysql mysql -uroot -prootpassword demo -e \
  "INSERT INTO orders (customer_name, product, quantity, price) VALUES ('Frank', 'Webcam', 1, 89.99);"

# Update an existing order
docker exec -i mysql mysql -uroot -prootpassword demo -e \
  "UPDATE orders SET quantity = 5, price = 149.95 WHERE customer_name = 'Bob';"
```

The new insert and the update should appear in the Kafka topic within the poll interval (5 seconds).

### Step 4: Clean Up

```bash
curl -X DELETE http://localhost:8083/connectors/jdbc-source-orders
```

---

## Elasticsearch Sink Connector Example

### End-to-End Pipeline

```mermaid
graph LR
    subgraph "MySQL"
        OT[orders table]
    end

    subgraph "Kafka Connect"
        JDBC[JDBC Source]
        OT --> JDBC
        ES_SINK[ES Sink]
    end

    subgraph "Kafka"
        KT[mysql-orders]
        JDBC --> KT
        KT --> ES_SINK
    end

    subgraph "Elasticsearch"
        IDX[orders index]
        ES_SINK --> IDX
    end

    style JDBC fill:#4CAF50,color:#fff
    style ES_SINK fill:#FF9800,color:#fff
    style KT fill:#2196F3,color:#fff
```

### Step 1: Ensure Data Exists in the Topic

Make sure the JDBC source connector from the previous section is running, or create it again.

### Step 2: Create the Elasticsearch Sink Connector

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "elasticsearch-sink-orders",
    "config": {
      "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
      "tasks.max": "1",
      "topics": "mysql-orders",
      "connection.url": "http://elasticsearch:9200",
      "type.name": "_doc",
      "key.ignore": "false",
      "schema.ignore": "true",
      "behavior.on.null.values": "delete",
      "behavior.on.malformed.documents": "warn",
      "write.method": "upsert",
      "errors.tolerance": "all",
      "errors.deadletterqueue.topic.name": "es-sink-dlq",
      "errors.deadletterqueue.topic.replication.factor": 1,
      "errors.deadletterqueue.context.headers.enable": true
    }
  }'
```

### Step 3: Verify Data in Elasticsearch

```bash
# Check connector status
curl -s http://localhost:8083/connectors/elasticsearch-sink-orders/status | python3 -m json.tool

# Query Elasticsearch for the data
curl -s http://localhost:9200/mysql-orders/_search?pretty

# Count documents
curl -s http://localhost:9200/mysql-orders/_count?pretty
```

### Step 4: Verify End-to-End Flow

```bash
# Insert a new order in MySQL
docker exec -i mysql mysql -uroot -prootpassword demo -e \
  "INSERT INTO orders (customer_name, product, quantity, price) VALUES ('Grace', 'Tablet', 1, 499.99);"

# Wait a few seconds, then check Elasticsearch
sleep 10
curl -s "http://localhost:9200/mysql-orders/_search?q=customer_name:Grace&pretty"
```

### Step 5: Clean Up

```bash
curl -X DELETE http://localhost:8083/connectors/elasticsearch-sink-orders
curl -X DELETE http://localhost:8083/connectors/jdbc-source-orders
```

---

## Configuring SMTs

### Example: Complete Pipeline with Multiple SMTs

```mermaid
graph LR
    DB[(MySQL)] --> SC[JDBC Source]
    SC --> SMT1["ValueToKey<br/>(extract id)"]
    SMT1 --> SMT2["InsertField<br/>(add env=prod)"]
    SMT2 --> SMT3["MaskField<br/>(mask price)"]
    SMT3 --> SMT4["ReplaceField<br/>(rename cols)"]
    SMT4 --> SMT5["RegexRouter<br/>(rename topic)"]
    SMT5 --> KT[Kafka Topic]

    style SC fill:#4CAF50,color:#fff
    style SMT1 fill:#FFC107,color:#000
    style SMT2 fill:#FFC107,color:#000
    style SMT3 fill:#FFC107,color:#000
    style SMT4 fill:#FFC107,color:#000
    style SMT5 fill:#FFC107,color:#000
    style KT fill:#2196F3,color:#fff
```

### Connector with Chained SMTs

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc-source-with-smts",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
      "tasks.max": "1",
      "connection.url": "jdbc:mysql://mysql:3306/demo",
      "connection.user": "root",
      "connection.password": "rootpassword",
      "table.whitelist": "orders",
      "mode": "timestamp+incrementing",
      "incrementing.column.name": "id",
      "timestamp.column.name": "updated_at",
      "topic.prefix": "raw-",
      "poll.interval.ms": "5000",

      "transforms": "createKey,extractKey,addEnv,maskPrice,renameTopic",

      "transforms.createKey.type": "org.apache.kafka.connect.transforms.ValueToKey",
      "transforms.createKey.fields": "id",

      "transforms.extractKey.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
      "transforms.extractKey.field": "id",

      "transforms.addEnv.type": "org.apache.kafka.connect.transforms.InsertField$Value",
      "transforms.addEnv.static.field": "environment",
      "transforms.addEnv.static.value": "production",

      "transforms.maskPrice.type": "org.apache.kafka.connect.transforms.MaskField$Value",
      "transforms.maskPrice.fields": "price",

      "transforms.renameTopic.type": "org.apache.kafka.connect.transforms.RegexRouter",
      "transforms.renameTopic.regex": "raw-(.*)",
      "transforms.renameTopic.replacement": "processed-$1"
    }
  }'
```

### Verify the Transformation

```bash
# The topic name should be "processed-orders" (not "raw-orders")
docker exec kafka kafka-topics --list --bootstrap-server kafka:29092 | grep processed

# Consume and inspect the transformed records
docker exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic processed-orders \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" | "
```

Expected output should show:
- Key is the extracted `id` field
- An `environment` field with value `production` is added
- The `price` field is masked (zero value)
- Topic is `processed-orders` instead of `raw-orders`

### Conditional SMT Example: Filter Tombstones

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "sink-with-filter",
    "config": {
      "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
      "tasks.max": "1",
      "topics": "processed-orders",
      "connection.url": "http://elasticsearch:9200",
      "schema.ignore": "true",
      "key.ignore": "false",

      "transforms": "dropNulls",
      "transforms.dropNulls.type": "org.apache.kafka.connect.transforms.Filter",
      "transforms.dropNulls.predicate": "isTombstone",
      "predicates": "isTombstone",
      "predicates.isTombstone.type": "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone"
    }
  }'
```

---

## REST API Commands Reference

### Cluster Information

```bash
# Get Connect worker info
curl -s http://localhost:8083/ | python3 -m json.tool

# List installed connector plugins
curl -s http://localhost:8083/connector-plugins | python3 -m json.tool
```

### Connector Lifecycle Management

```bash
# List all connectors
curl -s http://localhost:8083/connectors | python3 -m json.tool

# Get full connector info (config + status + tasks)
curl -s http://localhost:8083/connectors/my-connector | python3 -m json.tool

# Get only the config
curl -s http://localhost:8083/connectors/my-connector/config | python3 -m json.tool

# Get connector status
curl -s http://localhost:8083/connectors/my-connector/status | python3 -m json.tool

# Pause a connector (stops data flow, keeps connector registered)
curl -X PUT http://localhost:8083/connectors/my-connector/pause

# Resume a paused connector
curl -X PUT http://localhost:8083/connectors/my-connector/resume

# Restart a connector (restart all tasks)
curl -X POST http://localhost:8083/connectors/my-connector/restart

# Restart a specific task
curl -X POST http://localhost:8083/connectors/my-connector/tasks/0/restart

# Delete a connector
curl -X DELETE http://localhost:8083/connectors/my-connector
```

### Connector Configuration Validation

```bash
# Validate a connector configuration before creating it
curl -X PUT http://localhost:8083/connector-plugins/FileStreamSourceConnector/config/validate \
  -H "Content-Type: application/json" \
  -d '{
    "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
    "tasks.max": "1",
    "file": "/data/test.txt",
    "topic": "test-topic"
  }' | python3 -m json.tool
```

### Useful One-Liners

```bash
# Get status of ALL connectors in one shot
curl -s http://localhost:8083/connectors?expand=status | python3 -m json.tool

# Get status + info for all connectors
curl -s http://localhost:8083/connectors?expand=status\&expand=info | python3 -m json.tool

# List only FAILED connectors
curl -s http://localhost:8083/connectors?expand=status | \
  python3 -c "
import sys, json
data = json.load(sys.stdin)
for name, info in data.items():
    state = info['status']['connector']['state']
    if state == 'FAILED':
        print(f'{name}: {state}')
"

# Restart all FAILED tasks across all connectors
for connector in $(curl -s http://localhost:8083/connectors | python3 -c "import sys,json; [print(c) for c in json.load(sys.stdin)]"); do
  for task in $(curl -s "http://localhost:8083/connectors/$connector/status" | \
    python3 -c "import sys,json; d=json.load(sys.stdin); [print(t['id']) for t in d.get('tasks',[]) if t['state']=='FAILED']" 2>/dev/null); do
    echo "Restarting $connector task $task"
    curl -X POST "http://localhost:8083/connectors/$connector/tasks/$task/restart"
  done
done
```

---

## Monitoring Kafka Connect

### Key Metrics to Monitor

```mermaid
graph TB
    subgraph "Kafka Connect Monitoring"
        subgraph "Worker Metrics"
            WM1[connector-count]
            WM2[task-count]
            WM3[connector-startup-attempts-total]
        end

        subgraph "Source Task Metrics"
            SM1[source-record-poll-rate]
            SM2[source-record-write-rate]
            SM3[source-record-poll-total]
            SM4[poll-batch-avg-time-ms]
        end

        subgraph "Sink Task Metrics"
            SK1[sink-record-read-rate]
            SK2[sink-record-send-rate]
            SK3[offset-commit-completion-rate]
            SK4[put-batch-avg-time-ms]
        end

        subgraph "Error Metrics"
            EM1[total-errors-logged]
            EM2[total-record-errors]
            EM3[total-retries]
            EM4[deadletterqueue-produce-requests]
        end
    end
```

### JMX Monitoring

Kafka Connect exposes metrics via JMX. Enable JMX in the Connect worker:

```yaml
# In docker-compose, add to kafka-connect environment:
KAFKA_JMX_OPTS: "-Dcom.sun.management.jmxremote
  -Dcom.sun.management.jmxremote.port=9999
  -Dcom.sun.management.jmxremote.authenticate=false
  -Dcom.sun.management.jmxremote.ssl=false"
KAFKA_JMX_PORT: 9999
```

### Important JMX MBeans

| MBean | Metric | Description |
|-------|--------|-------------|
| `kafka.connect:type=connect-worker-metrics` | `connector-count` | Number of connectors |
| `kafka.connect:type=connect-worker-metrics` | `task-count` | Number of running tasks |
| `kafka.connect:type=connector-metrics,connector={name}` | `status` | Connector state |
| `kafka.connect:type=source-task-metrics,connector={name},task={id}` | `source-record-poll-rate` | Records polled/sec |
| `kafka.connect:type=sink-task-metrics,connector={name},task={id}` | `sink-record-read-rate` | Records read/sec |
| `kafka.connect:type=task-error-metrics,connector={name},task={id}` | `total-errors-logged` | Total errors |

### Health Check Script

```bash
#!/bin/bash
# connect-health-check.sh

CONNECT_URL="${1:-http://localhost:8083}"

echo "=== Kafka Connect Health Check ==="
echo ""

# Check if Connect is reachable
if ! curl -s "$CONNECT_URL/" > /dev/null 2>&1; then
  echo "CRITICAL: Kafka Connect is not reachable at $CONNECT_URL"
  exit 2
fi

# Get all connectors with status
CONNECTORS=$(curl -s "$CONNECT_URL/connectors?expand=status")

echo "$CONNECTORS" | python3 -c "
import sys, json

data = json.load(sys.stdin)
if not data:
    print('No connectors found.')
    sys.exit(0)

failed = []
for name, info in data.items():
    conn_state = info['status']['connector']['state']
    tasks = info['status'].get('tasks', [])
    task_states = [t['state'] for t in tasks]
    failed_tasks = [t for t in tasks if t['state'] == 'FAILED']

    status_icon = 'OK' if conn_state == 'RUNNING' and not failed_tasks else 'FAIL'
    print(f'  [{status_icon}] {name}: connector={conn_state}, tasks={task_states}')

    if conn_state == 'FAILED' or failed_tasks:
        failed.append(name)

print()
if failed:
    print(f'WARNING: {len(failed)} connector(s) have failures: {failed}')
    sys.exit(1)
else:
    print(f'All {len(data)} connector(s) healthy.')
    sys.exit(0)
"
```

### Prometheus + Grafana Setup (Overview)

For production monitoring, export JMX metrics to Prometheus using the JMX Exporter agent:

```yaml
# Add to kafka-connect in docker-compose
kafka-connect:
  environment:
    KAFKA_OPTS: "-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=9404:/opt/jmx-exporter/connect-config.yml"
  volumes:
    - ./jmx-exporter:/opt/jmx-exporter
```

Key dashboards to create:
- **Connector status overview** -- running/paused/failed counts
- **Throughput** -- records per second per connector
- **Lag** -- consumer lag for sink connectors
- **Errors** -- error rate and DLQ message count
- **Latency** -- poll/put batch time

---

## Tear Down

```bash
# Stop and remove all containers
docker compose -f docker-compose-connect.yml down -v

# Remove generated files
rm -rf connect-data mysql-init
```
