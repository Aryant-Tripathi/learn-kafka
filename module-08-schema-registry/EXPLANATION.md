# Module 08 - Schema Registry & Serialization

## Table of Contents
1. [Why Schema Registry?](#why-schema-registry)
2. [What is Schema Registry?](#what-is-schema-registry)
3. [Supported Formats](#supported-formats)
4. [Avro In Depth](#avro-in-depth)
5. [Compatibility Modes](#compatibility-modes)
6. [Subject Naming Strategies](#subject-naming-strategies)
7. [Schema Registry REST API](#schema-registry-rest-api)
8. [How Serialization Works](#how-serialization-works)
9. [Best Practices for Schema Design](#best-practices-for-schema-design)

---

## Why Schema Registry?

In Kafka, producers and consumers are decoupled -- they do not communicate directly. This creates a fundamental challenge: **how do you ensure that the data a producer writes can be correctly read by a consumer?**

### The Problem Without Schema Registry

```mermaid
graph LR
    subgraph "Without Schema Registry"
        P1["Producer v1<br/>{name, email}"] -->|write| T[Kafka Topic]
        P2["Producer v2<br/>{name, email, age}"] -->|write| T
        T -->|read| C1["Consumer<br/>expects {name, email}<br/>BREAKS on v2 data!"]
    end
```

Without a schema contract:
- **Producers can change message format at any time**, breaking consumers
- **No validation** -- malformed data enters Kafka and is discovered only at consumption time
- **No documentation** -- what fields exist? what types are they? are they required?
- **No evolution path** -- how do you safely add, remove, or modify fields?

### The Solution: Schema Registry

Schema Registry acts as a **contract enforcement layer** between producers and consumers:

```mermaid
graph TB
    subgraph "With Schema Registry"
        SR[Schema Registry<br/>Stores and validates schemas]

        P1["Producer"] -->|"1. Register schema<br/>2. Serialize with schema ID"| SR
        P1 -->|"3. Write data<br/>(schema ID + bytes)"| T[Kafka Topic]
        T -->|"4. Read data"| C1["Consumer"]
        C1 -->|"5. Fetch schema by ID<br/>6. Deserialize"| SR
    end
```

Benefits:
- **Schema validation**: Producers cannot write data that does not conform to a registered schema
- **Compatibility enforcement**: Schema changes must be compatible with previous versions
- **Self-documenting**: The schema IS the documentation
- **Safe evolution**: Add fields, remove fields, change defaults -- all governed by compatibility rules
- **Decoupled versioning**: Producers and consumers can evolve independently as long as they follow compatibility rules

---

## What is Schema Registry?

Schema Registry is a **centralized service** (originally from Confluent, but open-source) that stores and manages schemas for Kafka topics. It runs as a separate process alongside your Kafka cluster.

### Architecture

```mermaid
graph TB
    subgraph "Schema Registry Architecture"
        direction TB

        subgraph Clients
            P1[Producer 1]
            P2[Producer 2]
            C1[Consumer 1]
            C2[Consumer 2]
        end

        subgraph "Schema Registry Cluster"
            SR1["Schema Registry<br/>Instance 1 (Leader)"]
            SR2["Schema Registry<br/>Instance 2 (Follower)"]
        end

        subgraph "Kafka Cluster"
            ST["_schemas topic<br/>(compact, single partition)<br/>Stores all schemas"]
        end

        P1 & P2 -->|"REST API<br/>Register/Get schemas"| SR1
        C1 & C2 -->|"REST API<br/>Get schemas"| SR1
        SR1 <-->|"Replicate"| SR2
        SR1 & SR2 -->|"Persist schemas"| ST
    end
```

Key points:
- Schema Registry stores schemas in a special Kafka topic called `_schemas`
- It exposes a REST API for registering, fetching, and validating schemas
- It can be deployed as a cluster for high availability (leader-follower model)
- Schemas are identified by a **subject** (usually topic name + key/value) and a **version**
- Each schema also has a globally unique **schema ID** (integer)

---

## Supported Formats

Schema Registry supports three serialization formats:

| Format | Description | Strengths | Weaknesses |
|--------|-------------|-----------|------------|
| **Avro** | Binary format with schema defined in JSON | Compact, fast, excellent evolution | Requires schema to read, not human-readable |
| **Protobuf** | Google's binary format | Very compact, strongly typed, multi-language | More complex schema definitions |
| **JSON Schema** | JSON with a schema specification | Human-readable, familiar | Larger payloads, slower serialization |

### When to Use Each

- **Avro**: Most common choice for Kafka. Excellent for data pipelines, event streaming, and any case where compactness and evolution matter.
- **Protobuf**: Great for gRPC-heavy environments, cross-language communication, and when you need nested message types.
- **JSON Schema**: Good for debugging (human-readable) and when teams are already using JSON and want lightweight schema enforcement.

---

## Avro In Depth

Apache Avro is the most commonly used serialization format with Kafka and Schema Registry.

### Schema Definition (.avsc Files)

Avro schemas are written in JSON. Here is a comprehensive example:

```json
{
  "type": "record",
  "name": "UserEvent",
  "namespace": "com.kafka.schema.avro",
  "doc": "Represents a user action event",
  "fields": [
    {
      "name": "userId",
      "type": "string",
      "doc": "Unique identifier for the user"
    },
    {
      "name": "eventType",
      "type": {
        "type": "enum",
        "name": "EventType",
        "symbols": ["CLICK", "VIEW", "PURCHASE", "LOGOUT"]
      },
      "doc": "Type of event"
    },
    {
      "name": "timestamp",
      "type": "long",
      "doc": "Event timestamp in milliseconds since epoch"
    },
    {
      "name": "metadata",
      "type": ["null", "string"],
      "default": null,
      "doc": "Optional metadata (nullable union type)"
    },
    {
      "name": "amount",
      "type": ["null", "double"],
      "default": null,
      "doc": "Purchase amount (only for PURCHASE events)"
    },
    {
      "name": "tags",
      "type": {
        "type": "array",
        "items": "string"
      },
      "default": [],
      "doc": "Tags associated with the event"
    }
  ]
}
```

### Avro Types

#### Primitive Types
| Type | Description | Java Mapping |
|------|-------------|-------------|
| `null` | No value | null |
| `boolean` | True/false | boolean |
| `int` | 32-bit signed integer | int |
| `long` | 64-bit signed integer | long |
| `float` | 32-bit IEEE 754 | float |
| `double` | 64-bit IEEE 754 | double |
| `bytes` | Byte sequence | ByteBuffer |
| `string` | Unicode character sequence | String (or CharSequence) |

#### Complex Types
| Type | Description | Example |
|------|-------------|---------|
| `record` | Named collection of fields | `{"type": "record", "name": "User", "fields": [...]}` |
| `enum` | Fixed set of symbols | `{"type": "enum", "symbols": ["A", "B"]}` |
| `array` | Ordered collection | `{"type": "array", "items": "string"}` |
| `map` | String-keyed map | `{"type": "map", "values": "int"}` |
| `union` | One of several types | `["null", "string"]` (nullable string) |
| `fixed` | Fixed-size byte array | `{"type": "fixed", "size": 16, "name": "md5"}` |

### Schema Evolution Rules

Schema evolution allows you to change the schema over time while maintaining compatibility.

**Safe changes (backward compatible):**
- Add a field WITH a default value
- Remove a field that HAS a default value

**Unsafe changes (breaking):**
- Add a field WITHOUT a default value
- Remove a field WITHOUT a default value
- Change a field's type (int -> string)
- Rename a field

```mermaid
graph LR
    subgraph "Evolution Example"
        V1["v1: {name, email}"]
        V2["v2: {name, email, age=0}"]
        V3["v3: {name, email, age=0, country='US'}"]

        V1 -->|"Add age with default 0<br/>(backward compatible)"| V2
        V2 -->|"Add country with default 'US'<br/>(backward compatible)"| V3
    end
```

---

## Compatibility Modes

Schema Registry enforces compatibility rules when a new schema version is registered. The compatibility mode determines what changes are allowed.

### Compatibility Matrix

```mermaid
graph TB
    subgraph "Compatibility Modes"
        direction TB

        BACK["BACKWARD<br/>New schema can read old data<br/>Can ADD fields with defaults<br/>Can DELETE fields"]
        FORW["FORWARD<br/>Old schema can read new data<br/>Can DELETE fields with defaults<br/>Can ADD fields"]
        FULL["FULL<br/>Both backward AND forward<br/>Can ADD fields with defaults<br/>Can DELETE fields with defaults"]
        NONE["NONE<br/>No compatibility check<br/>Any change allowed<br/>DANGEROUS in production"]
    end
```

| Mode | Description | Allowed Changes | Use Case |
|------|-------------|----------------|----------|
| **BACKWARD** (default) | New consumers can read data from old producers | Add fields WITH defaults, remove fields | Most common -- upgrade consumers first |
| **BACKWARD_TRANSITIVE** | Same as BACKWARD, checked against ALL previous versions | Same as BACKWARD | Strict backward compat across all versions |
| **FORWARD** | Old consumers can read data from new producers | Remove fields WITH defaults, add fields | Upgrade producers first |
| **FORWARD_TRANSITIVE** | Same as FORWARD, checked against ALL previous versions | Same as FORWARD | Strict forward compat across all versions |
| **FULL** | Both backward AND forward compatible | Add/remove fields WITH defaults only | Maximum safety |
| **FULL_TRANSITIVE** | FULL checked against ALL previous versions | Same as FULL | Maximum safety across all versions |
| **NONE** | No compatibility checks | Anything | Development/testing only |

### Transitive vs Non-Transitive

- **Non-transitive** (BACKWARD, FORWARD, FULL): Checks compatibility only against the **immediately previous** version.
- **Transitive** (BACKWARD_TRANSITIVE, etc.): Checks compatibility against **ALL** previous versions. Stricter but safer.

### Example: BACKWARD Compatibility

```
v1: {name: string, email: string}
v2: {name: string, email: string, age: int, default: 0}  -- OK (new field has default)
v3: {name: string, age: int, default: 0}                  -- OK (removed email, consumers with v3 can still read v2 data)

REJECTED: {name: string, email: string, age: int}         -- FAIL (age has no default; v2 consumer cannot read v1 data)
```

---

## Subject Naming Strategies

A **subject** in Schema Registry is the scope under which schemas are versioned and compatibility is checked. The naming strategy determines how subjects map to topics.

| Strategy | Subject Name Pattern | Use Case |
|----------|---------------------|----------|
| **TopicNameStrategy** (default) | `<topic>-key`, `<topic>-value` | One schema per topic. Most common. |
| **RecordNameStrategy** | `<fully-qualified-record-name>` | Multiple record types per topic. Schema versioned by record name. |
| **TopicRecordNameStrategy** | `<topic>-<fully-qualified-record-name>` | Multiple record types per topic, with per-topic versioning. |

### TopicNameStrategy (Default)
- Topic `orders` has subjects `orders-key` and `orders-value`
- Simple and intuitive: one schema per topic
- Best when each topic has a single event type

### RecordNameStrategy
- Schema for `com.kafka.schema.avro.UserEvent` has subject `com.kafka.schema.avro.UserEvent`
- Allows multiple event types on the same topic
- Compatibility is enforced per record type, not per topic

### TopicRecordNameStrategy
- Topic `events` with record `UserEvent` has subject `events-com.kafka.schema.avro.UserEvent`
- Combines topic and record name for finer-grained control

---

## Schema Registry REST API

Schema Registry exposes a REST API for managing schemas. Default port: **8081**.

### Key Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/subjects` | List all subjects |
| GET | `/subjects/{subject}/versions` | List all versions for a subject |
| GET | `/subjects/{subject}/versions/{version}` | Get a specific schema version |
| GET | `/subjects/{subject}/versions/latest` | Get the latest schema version |
| POST | `/subjects/{subject}/versions` | Register a new schema |
| POST | `/compatibility/subjects/{subject}/versions/{version}` | Test compatibility |
| GET | `/schemas/ids/{id}` | Get schema by global ID |
| GET | `/config` | Get global compatibility level |
| PUT | `/config` | Set global compatibility level |
| PUT | `/config/{subject}` | Set compatibility level for a subject |
| DELETE | `/subjects/{subject}` | Delete a subject (soft delete) |

### Example API Calls

```bash
# List all subjects
curl http://localhost:8081/subjects

# Register a new schema for "users-value" subject
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\"}]}"}' \
  http://localhost:8081/subjects/users-value/versions

# Get the latest schema for a subject
curl http://localhost:8081/subjects/users-value/versions/latest

# Test compatibility of a new schema
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\",\"default\":0}]}"}' \
  http://localhost:8081/compatibility/subjects/users-value/versions/latest

# Set compatibility level for a subject
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "BACKWARD"}' \
  http://localhost:8081/config/users-value

# Get schema by global ID
curl http://localhost:8081/schemas/ids/1
```

---

## How Serialization Works

When using Schema Registry with Kafka, the serialization process adds a schema ID to each message. This is how the producer and consumer coordinate which schema to use.

### Serialization Flow (Producer Side)

```mermaid
sequenceDiagram
    participant P as Producer
    participant SR as Schema Registry
    participant K as Kafka Broker

    P->>SR: 1. Register schema (or get existing ID)
    SR-->>P: 2. Return schema ID (e.g., ID=1)
    Note over P: 3. Serialize data using Avro schema
    Note over P: 4. Prepend magic byte (0x0) + schema ID (4 bytes)
    P->>K: 5. Send message: [0x0][00 00 00 01][avro bytes...]
    Note over K: 6. Store message as opaque bytes
```

### Deserialization Flow (Consumer Side)

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant C as Consumer
    participant SR as Schema Registry

    K->>C: 1. Receive message: [0x0][00 00 00 01][avro bytes...]
    Note over C: 2. Read magic byte (0x0) and schema ID (1)
    C->>SR: 3. Fetch schema for ID=1 (cached locally after first fetch)
    SR-->>C: 4. Return Avro schema
    Note over C: 5. Deserialize avro bytes using the schema
    Note over C: 6. Return deserialized object
```

### Wire Format

Every message serialized with Schema Registry uses this wire format:

```
Byte 0:     Magic byte (always 0x0)
Bytes 1-4:  Schema ID (4-byte big-endian integer)
Bytes 5+:   Serialized data (Avro binary, Protobuf, or JSON)
```

The magic byte and schema ID overhead is only 5 bytes -- negligible compared to the payload.

### Schema Caching

Both `KafkaAvroSerializer` and `KafkaAvroDeserializer` cache schemas locally:
- **Producer**: Caches the mapping from schema -> schema ID (avoids re-registering)
- **Consumer**: Caches the mapping from schema ID -> schema (avoids repeated REST calls)

This means Schema Registry is only called once per unique schema, making the performance overhead minimal.

---

## Best Practices for Schema Design

### 1. Always Use Default Values for New Fields
```json
{"name": "age", "type": "int", "default": 0}
```
This ensures backward compatibility -- old data that lacks the field will use the default.

### 2. Use Union Types for Optional Fields
```json
{"name": "nickname", "type": ["null", "string"], "default": null}
```
The `["null", "string"]` union with `null` default makes the field optional.

### 3. Use FULL_TRANSITIVE Compatibility in Production
This is the strictest mode and ensures that any version of the schema can read data written by any other version.

### 4. Never Reuse Field Names with Different Types
Once a field is defined as `string`, never redefine it as `int` in a future version -- even after removing it.

### 5. Use Namespaces
```json
{"namespace": "com.mycompany.events", "name": "UserEvent"}
```
Namespaces prevent naming collisions and make schemas self-documenting.

### 6. Document Fields
```json
{"name": "userId", "type": "string", "doc": "The unique identifier for the user, UUID format"}
```

### 7. Prefer Specific Types Over Strings
Use `enum` for known sets of values, `int`/`long` for numbers, `boolean` for flags. Do not encode everything as strings.

### 8. Design for the Consumer
Think about what consumers need. Include only the fields that are necessary and useful. Avoid bloating schemas with internal implementation details.

### 9. Use Logical Types for Rich Semantics
```json
{"name": "createdAt", "type": "long", "logicalType": "timestamp-millis"}
{"name": "id", "type": "string", "logicalType": "uuid"}
```

### 10. Version Your Schemas Thoughtfully
Do not make breaking changes. Plan your schema evolution path before implementing it.
