# Module 09 - Kafka Connect

## Table of Contents

1. [What is Kafka Connect?](#what-is-kafka-connect)
2. [Architecture Overview](#architecture-overview)
3. [Source Connectors vs Sink Connectors](#source-connectors-vs-sink-connectors)
4. [Workers: Standalone vs Distributed Mode](#workers-standalone-vs-distributed-mode)
5. [Converters and Serialization](#converters-and-serialization)
6. [Single Message Transforms (SMTs)](#single-message-transforms-smts)
7. [Popular Connectors](#popular-connectors)
8. [Debezium and Change Data Capture (CDC)](#debezium-and-change-data-capture-cdc)
9. [Dead Letter Queue in Connect](#dead-letter-queue-in-connect)
10. [Offset Management in Connect](#offset-management-in-connect)
11. [Exactly-Once Delivery in Connect](#exactly-once-delivery-in-connect)
12. [Connect REST API](#connect-rest-api)
13. [Building a Custom Connector](#building-a-custom-connector)
14. [Distributed Mode Deep Dive](#distributed-mode-deep-dive)

---

## What is Kafka Connect?

Kafka Connect is a **framework** for reliably streaming data between Apache Kafka and other data systems. Rather than writing custom producer/consumer code for every integration, Kafka Connect provides a standardized way to move data **into** Kafka (source connectors) and **out of** Kafka (sink connectors).

### Why Kafka Connect?

Without Kafka Connect, every team that needs to integrate a database, file system, or search engine with Kafka must write bespoke producer/consumer applications. This leads to:

- **Duplicated effort** across teams
- **Inconsistent error handling** and offset management
- **No standardized monitoring** or management
- **Difficult schema evolution** and data transformation

Kafka Connect solves all of these problems by providing:

| Feature | Benefit |
|---------|---------|
| Declarative configuration | No code required for standard integrations |
| Fault tolerance | Automatic recovery from worker failures |
| Scalability | Distributed mode for horizontal scaling |
| Offset tracking | Built-in exactly-once or at-least-once guarantees |
| REST API | Unified management interface |
| Plugin ecosystem | 200+ community and vendor connectors |

### Where Kafka Connect Fits

```mermaid
graph LR
    subgraph "Data Sources"
        DB[(Databases)]
        FS[File Systems]
        API[REST APIs]
        MQ[Message Queues]
    end

    subgraph "Kafka Connect"
        SC[Source Connectors]
        SK[Sink Connectors]
    end

    subgraph "Kafka Cluster"
        T1[Topics]
    end

    subgraph "Data Sinks"
        ES[(Elasticsearch)]
        S3[(S3 / Cloud Storage)]
        DW[(Data Warehouse)]
        HD[(HDFS)]
    end

    DB --> SC
    FS --> SC
    API --> SC
    MQ --> SC
    SC --> T1
    T1 --> SK
    SK --> ES
    SK --> S3
    SK --> DW
    SK --> HD

    style SC fill:#4CAF50,color:#fff
    style SK fill:#FF9800,color:#fff
    style T1 fill:#2196F3,color:#fff
```

---

## Architecture Overview

Kafka Connect's architecture is built on several key components that work together to enable reliable data streaming.

### Core Components

```mermaid
graph TB
    subgraph "Kafka Connect Architecture"
        subgraph "Worker Process"
            W[Worker]

            subgraph "Connector Instance"
                C[Connector]
                T1[Task 1]
                T2[Task 2]
                T3[Task 3]
            end

            subgraph "Pipeline"
                CV[Converter]
                SMT[Transforms SMTs]
            end
        end

        C --> T1
        C --> T2
        C --> T3
        T1 --> CV
        T2 --> CV
        T3 --> CV
        CV --> SMT
    end

    K[Kafka Cluster]
    SMT --> K

    style W fill:#9C27B0,color:#fff
    style C fill:#4CAF50,color:#fff
    style K fill:#2196F3,color:#fff
```

### Component Responsibilities

**Workers** are the JVM processes that execute connectors and tasks. They handle:
- REST API for connector management
- Configuration distribution
- Offset storage and commit
- Failure detection and task rebalancing

**Connectors** define the logical integration. A connector:
- Knows how to connect to the external system
- Determines how many tasks to create
- Divides the work among tasks (e.g., which tables to read from)

**Tasks** are the actual units of work. Each task:
- Handles a portion of the data (e.g., one table, one file)
- Runs in a thread within the worker process
- Produces or consumes records

**Converters** handle serialization/deserialization between Connect's internal data format and the byte format stored in Kafka topics.

**Transforms (SMTs)** apply lightweight, single-message transformations as data flows through Connect.

### Internal Data Flow

```mermaid
sequenceDiagram
    participant ES as External System
    participant T as Task
    participant CV as Converter
    participant SMT as Transform
    participant K as Kafka

    Note over ES,K: Source Connector Flow
    ES->>T: Poll for records
    T->>T: Create SourceRecord
    T->>SMT: Apply transforms
    SMT->>CV: Convert key/value
    CV->>K: ProducerRecord to topic

    Note over ES,K: Sink Connector Flow
    K->>CV: ConsumerRecord from topic
    CV->>SMT: Deserialize & apply transforms
    SMT->>T: SinkRecord
    T->>ES: Write to external system
```

---

## Source Connectors vs Sink Connectors

### Source Connectors

A source connector **imports data into Kafka** from an external system. It works by:

1. Polling the external system for new or changed data
2. Creating `SourceRecord` objects
3. Passing records through transforms and converters
4. Writing to Kafka topics

**Key characteristics:**
- The connector decides which topic(s) to write to
- Offsets track *where* in the source system reading has reached (e.g., a database table's auto-increment ID, a file position)
- Offsets are stored in a special Kafka topic (`connect-offsets`)

### Sink Connectors

A sink connector **exports data from Kafka** to an external system. It works by:

1. Consuming records from one or more Kafka topics
2. Deserializing and transforming the records
3. Writing to the external system
4. Committing Kafka consumer offsets

**Key characteristics:**
- The connector subscribes to Kafka topics (can use regex)
- Uses Kafka consumer group semantics
- Offsets are standard Kafka consumer offsets

### Comparison

```mermaid
graph LR
    subgraph "Source Connector"
        direction LR
        DB1[(MySQL)] -->|poll| ST[Source Task]
        ST -->|produce| KT1[Kafka Topic]
    end

    subgraph "Sink Connector"
        direction LR
        KT2[Kafka Topic] -->|consume| SKT[Sink Task]
        SKT -->|write| ES1[(Elasticsearch)]
    end

    style ST fill:#4CAF50,color:#fff
    style SKT fill:#FF9800,color:#fff
    style KT1 fill:#2196F3,color:#fff
    style KT2 fill:#2196F3,color:#fff
```

| Aspect | Source Connector | Sink Connector |
|--------|-----------------|----------------|
| Data direction | External system -> Kafka | Kafka -> External system |
| Offset type | Custom source offsets | Kafka consumer offsets |
| Offset storage | `connect-offsets` topic | `__consumer_offsets` topic |
| Topic selection | Configured in connector | Subscribed via config |
| Parallelism | Task per partition of source data | Task per Kafka partition |

---

## Workers: Standalone vs Distributed Mode

Workers are the runtime processes that host connectors and tasks. Kafka Connect supports two deployment modes.

### Standalone Mode

In standalone mode, a single worker process runs all connectors and tasks. Configuration is stored in local files.

**Use cases:**
- Development and testing
- Simple, single-server deployments
- Log collection on individual machines

**Characteristics:**
- Offsets stored in a local file
- No fault tolerance (if the worker dies, everything stops)
- Configuration via properties files
- No REST API rebalancing

### Distributed Mode

In distributed mode, multiple worker processes form a **Connect cluster**. They coordinate using Kafka itself (special internal topics).

**Use cases:**
- Production deployments
- High availability requirements
- Large-scale data pipelines

**Characteristics:**
- Offsets stored in Kafka topics
- Automatic fault tolerance and rebalancing
- Connectors submitted via REST API
- Configuration stored in Kafka topics

### Architecture Comparison

```mermaid
graph TB
    subgraph "Standalone Mode"
        SW[Single Worker]
        SF1[config-1.properties]
        SF2[config-2.properties]
        SLO[Local Offset File]

        SF1 --> SW
        SF2 --> SW
        SW --> SLO
    end

    subgraph "Distributed Mode"
        DW1[Worker 1]
        DW2[Worker 2]
        DW3[Worker 3]

        subgraph "Internal Kafka Topics"
            OT[connect-offsets]
            CT[connect-configs]
            ST[connect-status]
        end

        DW1 <--> OT
        DW1 <--> CT
        DW1 <--> ST
        DW2 <--> OT
        DW2 <--> CT
        DW2 <--> ST
        DW3 <--> OT
        DW3 <--> CT
        DW3 <--> ST
    end

    style SW fill:#FF9800,color:#fff
    style DW1 fill:#4CAF50,color:#fff
    style DW2 fill:#4CAF50,color:#fff
    style DW3 fill:#4CAF50,color:#fff
```

### Internal Topics in Distributed Mode

| Topic | Purpose | Default Name |
|-------|---------|-------------|
| Config topic | Stores connector and task configurations | `connect-configs` |
| Offset topic | Stores source connector offsets | `connect-offsets` |
| Status topic | Stores connector and task status | `connect-status` |

These topics are compacted and should have a **replication factor of 3** in production.

### Distributed Mode Task Distribution

```mermaid
graph TB
    subgraph "Connect Cluster"
        subgraph "Worker 1 (Leader)"
            C1[Connector A]
            T1A[Task A-0]
            T1B[Task A-1]
        end

        subgraph "Worker 2"
            T2A[Task A-2]
            T2B[Task B-0]
        end

        subgraph "Worker 3"
            C2[Connector B]
            T3A[Task B-1]
            T3B[Task B-2]
        end
    end

    subgraph "Kafka Cluster"
        KT1[Topic: orders]
        KT2[Topic: users]
    end

    T1A --> KT1
    T1B --> KT1
    T2A --> KT1
    T2B --> KT2
    T3A --> KT2
    T3B --> KT2

    style C1 fill:#9C27B0,color:#fff
    style C2 fill:#9C27B0,color:#fff
```

When a worker joins or leaves the cluster, the **leader worker** triggers a **rebalance**:

1. All tasks are temporarily stopped
2. The leader reassigns tasks across available workers
3. Tasks resume on their new (or same) worker
4. This process is similar to consumer group rebalancing

---

## Converters and Serialization

Converters sit between Kafka Connect's internal data format (`ConnectRecord` with `Schema` + `Struct`) and the serialized bytes stored in Kafka topics.

### Common Converters

| Converter | Class | Use Case |
|-----------|-------|----------|
| JSON | `org.apache.kafka.connect.json.JsonConverter` | Simple, human-readable |
| JSON (no schema) | `JsonConverter` with `schemas.enable=false` | Lightweight JSON |
| Avro | `io.confluent.connect.avro.AvroConverter` | Schema Registry, strong typing |
| Protobuf | `io.confluent.connect.protobuf.ProtobufConverter` | Schema Registry, compact |
| String | `org.apache.kafka.connect.storage.StringConverter` | Plain string data |
| ByteArray | `org.apache.kafka.connect.converters.ByteArrayConverter` | Raw bytes, passthrough |

### Converter Pipeline

```mermaid
graph LR
    subgraph "Source Path"
        SR[SourceRecord<br/>Schema + Struct] -->|key.converter| KB[Key Bytes]
        SR -->|value.converter| VB[Value Bytes]
        KB --> KP[Kafka Producer]
        VB --> KP
    end

    KP --> KT[Kafka Topic]

    subgraph "Sink Path"
        KT --> KC[Kafka Consumer]
        KC -->|key.converter| SKR[Key: Schema + Struct]
        KC -->|value.converter| SVR[Value: Schema + Struct]
        SKR --> SRec[SinkRecord]
        SVR --> SRec
    end

    style SR fill:#4CAF50,color:#fff
    style SRec fill:#FF9800,color:#fff
    style KT fill:#2196F3,color:#fff
```

### Important Configuration

```properties
# Worker-level converter defaults
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=true
value.converter.schemas.enable=true

# Can be overridden per connector
```

**Critical rule:** The converter used by the sink connector **must match** the converter used by the source connector (or whatever produced the data). A mismatch causes deserialization errors.

---

## Single Message Transforms (SMTs)

SMTs are lightweight, per-message transformations applied as data flows through Kafka Connect. They are configured in the connector properties and execute in a chain.

### SMT Pipeline

```mermaid
graph LR
    subgraph "Source Connector SMT Pipeline"
        SR[Source Record] --> SMT1[InsertField<br/>Add timestamp]
        SMT1 --> SMT2[ReplaceField<br/>Rename columns]
        SMT2 --> SMT3[MaskField<br/>Hide SSN]
        SMT3 --> CV[Converter]
        CV --> K[Kafka]
    end

    style SR fill:#4CAF50,color:#fff
    style SMT1 fill:#FFC107,color:#000
    style SMT2 fill:#FFC107,color:#000
    style SMT3 fill:#FFC107,color:#000
    style K fill:#2196F3,color:#fff
```

### Built-in SMTs

#### InsertField
Adds a field to the record key or value.

```json
{
  "transforms": "insertTS",
  "transforms.insertTS.type": "org.apache.kafka.connect.transforms.InsertField$Value",
  "transforms.insertTS.timestamp.field": "event_timestamp"
}
```

#### ReplaceField
Includes, excludes, or renames fields.

```json
{
  "transforms": "renameFields",
  "transforms.renameFields.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
  "transforms.renameFields.renames": "old_name:new_name,old_id:new_id",
  "transforms.renameFields.exclude": "internal_field"
}
```

#### MaskField
Replaces field values with a null/zero equivalent (for PII masking).

```json
{
  "transforms": "maskPII",
  "transforms.maskPII.type": "org.apache.kafka.connect.transforms.MaskField$Value",
  "transforms.maskPII.fields": "ssn,credit_card"
}
```

#### ValueToKey
Copies fields from the value to the record key.

```json
{
  "transforms": "createKey",
  "transforms.createKey.type": "org.apache.kafka.connect.transforms.ValueToKey",
  "transforms.createKey.fields": "user_id"
}
```

#### ExtractField
Extracts a single field from a struct and promotes it to the entire key or value.

```json
{
  "transforms": "extractId",
  "transforms.extractId.type": "org.apache.kafka.connect.transforms.ExtractField$Key",
  "transforms.extractId.field": "id"
}
```

#### TimestampRouter
Modifies the topic name based on the record timestamp (useful for time-based partitioning in sinks).

```json
{
  "transforms": "routeByDate",
  "transforms.routeByDate.type": "org.apache.kafka.connect.transforms.TimestampRouter",
  "transforms.routeByDate.topic.format": "${topic}-${timestamp}",
  "transforms.routeByDate.timestamp.format": "yyyyMMdd"
}
```

#### RegexRouter
Modifies the topic name using a regex replacement.

```json
{
  "transforms": "renameTopic",
  "transforms.renameTopic.type": "org.apache.kafka.connect.transforms.RegexRouter",
  "transforms.renameTopic.regex": "mydb\\.(.*)",
  "transforms.renameTopic.replacement": "prod-$1"
}
```

### Complete SMT Reference

| SMT | Purpose |
|-----|---------|
| `InsertField` | Add static or metadata fields |
| `ReplaceField` | Include/exclude/rename fields |
| `MaskField` | Null-mask sensitive fields |
| `ValueToKey` | Copy value fields to key |
| `ExtractField` | Promote single field to key/value |
| `SetSchemaMetadata` | Override schema name/version |
| `TimestampRouter` | Route to topics by timestamp |
| `RegexRouter` | Route to topics by regex |
| `Flatten` | Flatten nested structs |
| `Cast` | Cast field types |
| `TimestampConverter` | Convert between timestamp formats |
| `HeaderFrom` | Move fields to/from record headers |
| `InsertHeader` | Insert static headers |
| `DropHeaders` | Remove headers |
| `Filter` (with predicates) | Conditionally drop records |

### SMT Predicates (Conditional SMTs)

Since Kafka 2.6, you can apply SMTs conditionally using predicates:

```json
{
  "transforms": "dropDeletes",
  "transforms.dropDeletes.type": "org.apache.kafka.connect.transforms.Filter",
  "transforms.dropDeletes.predicate": "isDeleteEvent",
  "predicates": "isDeleteEvent",
  "predicates.isDeleteEvent.type": "org.apache.kafka.connect.transforms.predicates.RecordIsTombstone"
}
```

Available predicates:
- `RecordIsTombstone` -- matches records with null values
- `HasHeaderKey` -- matches records with a specific header
- `TopicNameMatches` -- matches records from specific topics

---

## Popular Connectors

### JDBC Source Connector

Reads data from any JDBC-compatible database into Kafka topics.

**Modes:**
- **Bulk mode:** Full table load on each poll
- **Incrementing mode:** Track new rows via auto-incrementing column
- **Timestamp mode:** Track changes via timestamp column
- **Timestamp+Incrementing:** Combines both for updates and inserts

```json
{
  "name": "jdbc-source",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:mysql://mysql:3306/mydb",
    "connection.user": "root",
    "connection.password": "password",
    "table.whitelist": "orders,customers",
    "mode": "timestamp+incrementing",
    "incrementing.column.name": "id",
    "timestamp.column.name": "updated_at",
    "topic.prefix": "mysql-",
    "poll.interval.ms": "5000"
  }
}
```

### JDBC Sink Connector

Writes data from Kafka topics into a JDBC-compatible database.

```json
{
  "name": "jdbc-sink",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "connection.url": "jdbc:postgresql://postgres:5432/analytics",
    "topics": "mysql-orders",
    "insert.mode": "upsert",
    "pk.mode": "record_value",
    "pk.fields": "id",
    "auto.create": "true",
    "auto.evolve": "true"
  }
}
```

### FileStream Connectors

Simple connectors included with Kafka for reading from and writing to files. Useful for development and testing.

```json
{
  "name": "file-source",
  "config": {
    "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
    "file": "/data/input.txt",
    "topic": "file-topic"
  }
}
```

### Elasticsearch Sink Connector

Writes data from Kafka topics into Elasticsearch indices.

```json
{
  "name": "es-sink",
  "config": {
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "connection.url": "http://elasticsearch:9200",
    "topics": "orders",
    "type.name": "_doc",
    "key.ignore": "false",
    "schema.ignore": "true",
    "behavior.on.malformed.documents": "warn"
  }
}
```

### S3 Sink Connector

Exports Kafka topic data to Amazon S3 in various formats.

```json
{
  "name": "s3-sink",
  "config": {
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "s3.bucket.name": "my-kafka-bucket",
    "s3.region": "us-east-1",
    "topics": "orders",
    "flush.size": "1000",
    "storage.class": "io.confluent.connect.s3.storage.S3Storage",
    "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
    "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "partition.duration.ms": "3600000",
    "path.format": "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
    "locale": "en-US",
    "timezone": "UTC"
  }
}
```

---

## Debezium and Change Data Capture (CDC)

Debezium is an open-source platform for **Change Data Capture (CDC)**. Instead of polling a database for changes (like JDBC Source), Debezium reads the database's **transaction log** (binlog, WAL, etc.) to capture every insert, update, and delete in real time.

### Why CDC over JDBC Polling?

| Aspect | JDBC Polling | Debezium CDC |
|--------|-------------|--------------|
| Captures deletes | No | Yes |
| Captures all changes | Misses rapid updates | Every change captured |
| Database impact | Queries add load | Reads log, minimal impact |
| Latency | Poll interval (seconds) | Near real-time (milliseconds) |
| Schema changes | Limited | Fully tracked |

### Debezium CDC Architecture

```mermaid
graph LR
    subgraph "Database"
        DB[(MySQL)]
        BL[Binary Log<br/>binlog]
        DB --> BL
    end

    subgraph "Kafka Connect"
        DC[Debezium MySQL<br/>Connector]
        BL -->|read binlog| DC
    end

    subgraph "Kafka"
        T1[mydb.orders]
        T2[mydb.customers]
        T3[mydb.schema-changes]
        DC --> T1
        DC --> T2
        DC --> T3
    end

    subgraph "Downstream"
        ES[(Elasticsearch)]
        DW[(Data Warehouse)]
        T1 --> ES
        T2 --> DW
    end

    style DC fill:#E91E63,color:#fff
    style DB fill:#FF9800,color:#fff
    style T1 fill:#2196F3,color:#fff
    style T2 fill:#2196F3,color:#fff
```

### Debezium Event Structure

Each Debezium event contains:

```json
{
  "schema": { "..." },
  "payload": {
    "before": { "id": 1, "name": "Alice", "email": "alice@old.com" },
    "after":  { "id": 1, "name": "Alice", "email": "alice@new.com" },
    "source": {
      "version": "2.4.0",
      "connector": "mysql",
      "name": "mydb",
      "ts_ms": 1677654321000,
      "db": "mydb",
      "table": "customers",
      "server_id": 1,
      "file": "mysql-bin.000003",
      "pos": 1234
    },
    "op": "u",
    "ts_ms": 1677654321123
  }
}
```

**Operation types (`op`):**
- `c` -- Create (INSERT)
- `u` -- Update (UPDATE)
- `d` -- Delete (DELETE)
- `r` -- Read (initial snapshot)

### Supported Databases

| Database | Log Type | Connector |
|----------|----------|-----------|
| MySQL | Binary log (binlog) | `io.debezium.connector.mysql.MySqlConnector` |
| PostgreSQL | Write-Ahead Log (WAL) | `io.debezium.connector.postgresql.PostgresConnector` |
| MongoDB | Oplog / Change Streams | `io.debezium.connector.mongodb.MongoDbConnector` |
| SQL Server | CT (Change Tracking) | `io.debezium.connector.sqlserver.SqlServerConnector` |
| Oracle | LogMiner / XStream | `io.debezium.connector.oracle.OracleConnector` |

---

## Dead Letter Queue in Connect

When a sink connector encounters a record it cannot process (bad data, schema mismatch, serialization error), it can route that record to a **Dead Letter Queue (DLQ)** instead of failing the entire task.

### DLQ Configuration

```json
{
  "errors.tolerance": "all",
  "errors.deadletterqueue.topic.name": "my-connector-dlq",
  "errors.deadletterqueue.topic.replication.factor": 3,
  "errors.deadletterqueue.context.headers.enable": true,
  "errors.log.enable": true,
  "errors.log.include.messages": true
}
```

### DLQ Flow

```mermaid
graph TB
    KT[Kafka Topic<br/>orders] --> SK[Sink Connector]

    SK -->|Valid records| ES[(External System)]
    SK -->|Invalid records| DLQ[Dead Letter Queue<br/>my-connector-dlq]

    DLQ --> Monitor[Alert / Monitor]
    DLQ --> Reprocess[Reprocessing<br/>Pipeline]

    style KT fill:#2196F3,color:#fff
    style SK fill:#FF9800,color:#fff
    style DLQ fill:#f44336,color:#fff
    style ES fill:#4CAF50,color:#fff
```

### Error Tolerance Modes

| Mode | Behavior |
|------|----------|
| `none` (default) | Task fails on first error |
| `all` | Skips bad records, optionally routes to DLQ |

### DLQ Headers

When `errors.deadletterqueue.context.headers.enable=true`, each DLQ record includes headers:

- `__connect.errors.topic` -- original topic
- `__connect.errors.partition` -- original partition
- `__connect.errors.offset` -- original offset
- `__connect.errors.connector.name` -- connector name
- `__connect.errors.task.id` -- task ID
- `__connect.errors.stage` -- pipeline stage where error occurred
- `__connect.errors.class.name` -- exception class
- `__connect.errors.exception.message` -- error message

---

## Offset Management in Connect

### Source Connector Offsets

Source connectors track their position in the source system using **custom offsets**. These offsets are:

- Defined by the connector (e.g., database row ID, file position, timestamp)
- Stored in the `connect-offsets` topic (distributed mode) or a local file (standalone mode)
- Keyed by a **source partition** identifier

```mermaid
graph LR
    subgraph "Source Connector"
        T1[Task: table=orders] -->|offset: id=1042| OT[connect-offsets topic]
        T2[Task: table=users] -->|offset: id=5671| OT
    end

    subgraph "Offset Record"
        OP[Key: connector + partition<br/>Value: position map]
    end

    OT --> OP

    style OT fill:#2196F3,color:#fff
```

**Offset commit flow:**
1. Task produces records to Kafka
2. Once records are acknowledged by Kafka, Connect commits the corresponding source offsets
3. On restart, the task reads the last committed offset and resumes from that position

### Sink Connector Offsets

Sink connectors use standard **Kafka consumer offsets** stored in the `__consumer_offsets` topic. The consumer group ID follows the pattern: `connect-<connector-name>`.

### Resetting Offsets

To reset a source connector's offsets (e.g., to re-read from the beginning):

1. Stop the connector
2. Delete or modify records in the `connect-offsets` topic
3. Restart the connector

Since Kafka 3.x, there is a REST API for managing offsets:
```bash
# Get current offsets
DELETE /connectors/{name}/offsets

# Patch offsets
PATCH /connectors/{name}/offsets
```

---

## Exactly-Once Delivery in Connect

Kafka Connect supports **exactly-once semantics (EOS)** for source connectors since Kafka 3.3.

### How It Works

Without EOS, source connectors provide **at-least-once delivery**: if a worker crashes after producing records but before committing offsets, those records will be produced again on restart.

With EOS enabled, Kafka Connect uses **transactions** to atomically write source records and commit offsets:

```mermaid
sequenceDiagram
    participant T as Source Task
    participant P as Kafka Producer<br/>(Transactional)
    participant K as Kafka Broker
    participant O as connect-offsets

    T->>P: Begin transaction
    T->>P: Send records batch
    P->>K: Write records to topic
    T->>P: Send offset update
    P->>O: Write offset to connect-offsets
    T->>P: Commit transaction
    P->>K: Commit transaction marker

    Note over T,K: All or nothing: records + offsets committed atomically
```

### Enabling EOS

```properties
# Worker-level configuration
exactly.once.source.support=enabled

# Also requires idempotent producers
producer.enable.idempotence=true
```

### Requirements for EOS

- Kafka broker version 3.3+
- Source connectors must be compatible (most are)
- Increases latency slightly due to transactional overhead
- `connect-offsets` topic must have transactional support

### Sink Connector EOS

Sink connectors achieve exactly-once semantics differently depending on the target system:
- **Idempotent writes:** If the target supports upserts (e.g., databases with primary keys), at-least-once + idempotent writes = effectively exactly-once
- **Transactional sinks:** Some connectors support writing to the sink within a Kafka transaction boundary

---

## Connect REST API

Kafka Connect exposes a REST API (default port 8083) for managing connectors in distributed mode.

### Key Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/` | Connect cluster info |
| `GET` | `/connectors` | List all connectors |
| `POST` | `/connectors` | Create a new connector |
| `GET` | `/connectors/{name}` | Get connector info |
| `GET` | `/connectors/{name}/config` | Get connector config |
| `PUT` | `/connectors/{name}/config` | Update connector config |
| `DELETE` | `/connectors/{name}` | Delete a connector |
| `GET` | `/connectors/{name}/status` | Get connector status |
| `POST` | `/connectors/{name}/restart` | Restart a connector |
| `GET` | `/connectors/{name}/tasks` | List connector tasks |
| `GET` | `/connectors/{name}/tasks/{id}/status` | Get task status |
| `POST` | `/connectors/{name}/tasks/{id}/restart` | Restart a task |
| `PUT` | `/connectors/{name}/pause` | Pause a connector |
| `PUT` | `/connectors/{name}/resume` | Resume a connector |
| `GET` | `/connector-plugins` | List installed plugins |
| `PUT` | `/connector-plugins/{type}/config/validate` | Validate config |

### Example Workflow

```bash
# List all connectors
curl http://localhost:8083/connectors

# Create a new connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my-source-connector",
    "config": {
      "connector.class": "FileStreamSource",
      "file": "/data/input.txt",
      "topic": "my-topic",
      "tasks.max": "1"
    }
  }'

# Check connector status
curl http://localhost:8083/connectors/my-source-connector/status

# Update connector config
curl -X PUT http://localhost:8083/connectors/my-source-connector/config \
  -H "Content-Type: application/json" \
  -d '{
    "connector.class": "FileStreamSource",
    "file": "/data/new-input.txt",
    "topic": "my-topic",
    "tasks.max": "2"
  }'

# Pause and resume
curl -X PUT http://localhost:8083/connectors/my-source-connector/pause
curl -X PUT http://localhost:8083/connectors/my-source-connector/resume

# Delete connector
curl -X DELETE http://localhost:8083/connectors/my-source-connector
```

---

## Building a Custom Connector

When no existing connector fits your needs, you can build a custom one by implementing the Kafka Connect interfaces.

### Source Connector Structure

```mermaid
graph TB
    subgraph "Custom Source Connector"
        SC[SourceConnector<br/>extends SourceConnector]
        ST[SourceTask<br/>extends SourceTask]

        SC -->|creates| ST

        SC -->|"start(props)"| SC1[Initialize connection info]
        SC -->|"taskConfigs(maxTasks)"| SC2[Return task configs]
        SC -->|"stop()"| SC3[Cleanup resources]

        ST -->|"start(props)"| ST1[Connect to source]
        ST -->|"poll()"| ST2[Return List of SourceRecord]
        ST -->|"stop()"| ST3[Close connection]
    end

    style SC fill:#9C27B0,color:#fff
    style ST fill:#4CAF50,color:#fff
```

### Key Interfaces

**SourceConnector:**
```java
public class MySourceConnector extends SourceConnector {
    public void start(Map<String, String> props) { /* init */ }
    public Class<? extends Task> taskClass() { return MySourceTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) { /* divide work */ }
    public void stop() { /* cleanup */ }
    public ConfigDef config() { /* define config schema */ }
    public String version() { return "1.0.0"; }
}
```

**SourceTask:**
```java
public class MySourceTask extends SourceTask {
    public void start(Map<String, String> props) { /* connect to source */ }
    public List<SourceRecord> poll() throws InterruptedException {
        // Return list of records, or null/empty to indicate no data
    }
    public void stop() { /* cleanup */ }
    public String version() { return "1.0.0"; }
}
```

**SinkConnector / SinkTask** follow a similar pattern, but `SinkTask.put(Collection<SinkRecord>)` replaces `poll()`.

### Packaging

Custom connectors are packaged as:
1. A **fat JAR** containing all dependencies
2. Or a **directory** with the connector JAR and dependency JARs

Place them in the `plugin.path` configured in the worker properties.

---

## Distributed Mode Deep Dive

### Leader Election and Rebalancing

In distributed mode, one worker is elected as the **leader**. The leader is responsible for:

- Assigning connectors and tasks to workers
- Triggering rebalances when workers join or leave
- Ensuring even distribution of work

```mermaid
sequenceDiagram
    participant W1 as Worker 1 (Leader)
    participant W2 as Worker 2
    participant W3 as Worker 3
    participant K as Kafka<br/>(Group Coordinator)

    Note over W1,K: New Connector Created
    W1->>K: Store config in connect-configs
    K-->>W2: Config update notification
    K-->>W3: Config update notification

    Note over W1,K: Rebalance Triggered
    W1->>W1: Compute assignment
    W1->>W2: Assign: Task A-1, Task B-0
    W1->>W3: Assign: Task A-2, Task B-1
    W1->>W1: Assign: Connector A, Task A-0, Connector B, Task B-2

    W1->>K: Update connect-status
    W2->>K: Update connect-status
    W3->>K: Update connect-status
```

### Incremental Cooperative Rebalancing

Starting with Kafka 2.3, Connect supports **incremental cooperative rebalancing**, which avoids stopping all tasks during a rebalance:

**Eager rebalancing (old):**
1. All tasks stop
2. Leader reassigns everything
3. All tasks restart

**Incremental cooperative rebalancing (new):**
1. Only affected tasks are revoked
2. Leader reassigns only the revoked tasks
3. Minimal disruption to running tasks

```properties
# Enable incremental cooperative rebalancing
connect.protocol=sessioned
```

### Scaling Considerations

- **Tasks.max:** The maximum number of tasks for a connector. The actual number may be less if the source data cannot be further parallelized.
- **Worker count:** Add workers to distribute load. Tasks are automatically rebalanced.
- **One connector per topic set:** Avoid overlapping topics between connectors of the same type.

```mermaid
graph TB
    subgraph "Scaling Kafka Connect"
        direction TB

        subgraph "Small Scale"
            S1[1 Worker<br/>All Tasks]
        end

        subgraph "Medium Scale"
            M1[Worker 1<br/>Tasks 0-2]
            M2[Worker 2<br/>Tasks 3-5]
        end

        subgraph "Large Scale"
            L1[Worker 1<br/>Tasks 0-1]
            L2[Worker 2<br/>Tasks 2-3]
            L3[Worker 3<br/>Tasks 4-5]
            L4[Worker 4<br/>Tasks 6-7]
        end
    end

    S1 -.->|Add worker| M1
    M2 -.->|Add workers| L1

    style S1 fill:#FF9800,color:#fff
    style M1 fill:#4CAF50,color:#fff
    style M2 fill:#4CAF50,color:#fff
    style L1 fill:#2196F3,color:#fff
    style L2 fill:#2196F3,color:#fff
    style L3 fill:#2196F3,color:#fff
    style L4 fill:#2196F3,color:#fff
```

---

## Summary

Kafka Connect is a critical piece of the Kafka ecosystem that eliminates the need for custom integration code. Key takeaways:

1. **Connectors** define the integration; **Tasks** do the actual work; **Workers** host the runtime
2. **Distributed mode** provides fault tolerance and scalability for production
3. **SMTs** allow lightweight transformations without additional processing steps
4. **Debezium CDC** captures every database change via transaction logs
5. **Dead Letter Queues** handle poison pills gracefully
6. **Exactly-once semantics** are available for source connectors since Kafka 3.3
7. The **REST API** provides full lifecycle management of connectors
8. **Incremental cooperative rebalancing** minimizes disruption during scaling events
