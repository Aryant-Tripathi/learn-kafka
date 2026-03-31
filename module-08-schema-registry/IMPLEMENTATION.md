# Module 08 - Schema Registry: Implementation Guide

## Table of Contents
1. [Docker Setup for Schema Registry](#docker-setup-for-schema-registry)
2. [Spring Boot Avro Configuration](#spring-boot-avro-configuration)
3. [Defining Avro Schemas](#defining-avro-schemas)
4. [Producing Avro Messages](#producing-avro-messages)
5. [Consuming Avro Messages](#consuming-avro-messages)
6. [Schema Registry REST API Examples](#schema-registry-rest-api-examples)
7. [Schema Evolution in Practice](#schema-evolution-in-practice)

---

## Docker Setup for Schema Registry

Add Schema Registry to your `docker-compose.yml` alongside Kafka and ZooKeeper.

### Docker Compose Addition

```yaml
  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    hostname: schema-registry
    container_name: schema-registry
    depends_on:
      - kafka
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:29092
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
```

### Architecture with Docker

```mermaid
graph TB
    subgraph "Docker Compose Stack"
        ZK[ZooKeeper<br/>:2181]
        K[Kafka Broker<br/>:9092 / :29092]
        SR[Schema Registry<br/>:8081]
        APP[Spring Boot App<br/>:8080]

        K --> ZK
        SR -->|"_schemas topic"| K
        APP -->|"produce/consume"| K
        APP -->|"register/fetch schemas"| SR
    end
```

### Verify Schema Registry Is Running

```bash
# Check Schema Registry health
curl http://localhost:8081/subjects
# Should return: []  (empty list, no schemas registered yet)

# Check config
curl http://localhost:8081/config
# Should return: {"compatibilityLevel":"BACKWARD"}
```

---

## Spring Boot Avro Configuration

### Application Configuration

```mermaid
graph LR
    subgraph "Configuration Flow"
        YML[application.yml] --> CFG[SchemaRegistryConfig]
        CFG --> PF[ProducerFactory<br/>KafkaAvroSerializer]
        CFG --> CF[ConsumerFactory<br/>KafkaAvroDeserializer]
        PF --> KT[KafkaTemplate]
        CF --> KLC[KafkaListenerContainerFactory]
    end
```

### Key Configuration Properties

The `application.yml` in this module configures:
- `schema.registry.url`: URL of the Schema Registry instance
- `key.serializer` / `value.serializer`: `KafkaAvroSerializer` for the producer
- `key.deserializer` / `value.deserializer`: `KafkaAvroDeserializer` for the consumer
- `specific.avro.reader`: When `true`, deserializes into generated Avro classes; when `false`, returns `GenericRecord`

### Using Specific vs Generic Records

| Approach | Class | Pros | Cons |
|----------|-------|------|------|
| **Specific Record** | Generated Java class (e.g., `UserEvent`) | Type-safe, IDE support | Requires code generation step, tighter coupling |
| **Generic Record** | `GenericRecord` | No code generation, flexible | No type safety, field access by string name |
| **POJO (JSON)** | Plain Java class | Simple, no Avro dependency | No binary efficiency, no schema evolution |

This module demonstrates the POJO + JSON approach for simplicity. For production Avro with generated classes, you would:
1. Define `.avsc` schema files
2. Use the `avro-maven-plugin` to generate Java classes at build time
3. Use those generated classes with `KafkaAvroSerializer`/`KafkaAvroDeserializer`

---

## Defining Avro Schemas

### Schema File: user-event.avsc

The Avro schema file lives in `src/main/resources/avro/user-event.avsc`.

```mermaid
graph TB
    subgraph "UserEvent Schema Structure"
        UE["UserEvent (record)"]
        UE --> F1["userId: string"]
        UE --> F2["eventType: string"]
        UE --> F3["timestamp: long"]
        UE --> F4["metadata: union(null, string)<br/>default: null"]
        UE --> F5["amount: union(null, double)<br/>default: null"]
        UE --> F6["tags: array of string<br/>default: []"]
        UE --> F7["version: int<br/>default: 1"]
    end
```

### Schema Design Decisions

1. **`userId` and `eventType` are required** (no default, no union with null) -- every event must have these.
2. **`metadata` and `amount` are optional** (union with null, default null) -- not all events have metadata or amounts.
3. **`tags` has an empty array default** -- this is safe for evolution because old data without tags gets an empty array.
4. **`version` has a default of 1** -- added for future evolution tracking, backward compatible.

---

## Producing Avro Messages

### Producer Flow

```mermaid
sequenceDiagram
    participant C as Controller
    participant P as AvroProducer
    participant KT as KafkaTemplate
    participant SR as Schema Registry
    participant K as Kafka Broker

    C->>P: sendEvent(UserEvent)
    P->>KT: send(topic, key, value)
    Note over KT: KafkaAvroSerializer kicks in
    KT->>SR: Register/lookup schema
    SR-->>KT: Schema ID
    Note over KT: Serialize: [magic byte][schema ID][avro bytes]
    KT->>K: ProducerRecord with serialized bytes
    K-->>KT: Ack
    KT-->>P: SendResult (metadata)
    P-->>C: Success response
```

### Key Points in AvroProducer

- Uses `KafkaTemplate<String, Object>` -- the value type is `Object` because the Avro serializer handles the actual serialization
- Sets the message key to `userId` for proper partitioning
- Uses callbacks to handle success and failure asynchronously
- The serializer automatically registers the schema with Schema Registry on first send

---

## Consuming Avro Messages

### Consumer Flow

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant KL as @KafkaListener
    participant SR as Schema Registry

    K->>KL: Raw bytes: [0x0][schema ID][avro bytes]
    Note over KL: KafkaAvroDeserializer kicks in
    KL->>SR: Fetch schema for ID (cached after first call)
    SR-->>KL: Avro schema
    Note over KL: Deserialize avro bytes using schema
    Note over KL: Return GenericRecord or SpecificRecord
    KL->>KL: Process deserialized message
```

### Key Points in AvroConsumer

- Uses `@KafkaListener` with a dedicated `ContainerFactory` configured for Avro deserialization
- Handles `GenericRecord` or specific record types depending on `specific.avro.reader` config
- Error handling via `ErrorHandler` for deserialization failures
- Consumer group manages offsets as usual

---

## Schema Registry REST API Examples

### Complete Workflow

```bash
# 1. Register a schema (v1)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{
    "schema": "{\"type\":\"record\",\"name\":\"UserEvent\",\"namespace\":\"com.kafka.schema.avro\",\"fields\":[{\"name\":\"userId\",\"type\":\"string\"},{\"name\":\"eventType\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":\"long\"}]}"
  }' \
  http://localhost:8081/subjects/user-events-value/versions
# Response: {"id": 1}

# 2. List all subjects
curl http://localhost:8081/subjects
# Response: ["user-events-value"]

# 3. Get all versions for a subject
curl http://localhost:8081/subjects/user-events-value/versions
# Response: [1]

# 4. Get the schema for version 1
curl http://localhost:8081/subjects/user-events-value/versions/1
# Response: {"subject":"user-events-value","version":1,"id":1,"schema":"..."}

# 5. Test compatibility of v2 (adding a field with default)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{
    "schema": "{\"type\":\"record\",\"name\":\"UserEvent\",\"namespace\":\"com.kafka.schema.avro\",\"fields\":[{\"name\":\"userId\",\"type\":\"string\"},{\"name\":\"eventType\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":\"long\"},{\"name\":\"metadata\",\"type\":[\"null\",\"string\"],\"default\":null}]}"
  }' \
  http://localhost:8081/compatibility/subjects/user-events-value/versions/latest
# Response: {"is_compatible": true}

# 6. Register v2 (compatible change)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{
    "schema": "{\"type\":\"record\",\"name\":\"UserEvent\",\"namespace\":\"com.kafka.schema.avro\",\"fields\":[{\"name\":\"userId\",\"type\":\"string\"},{\"name\":\"eventType\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":\"long\"},{\"name\":\"metadata\",\"type\":[\"null\",\"string\"],\"default\":null}]}"
  }' \
  http://localhost:8081/subjects/user-events-value/versions
# Response: {"id": 2}

# 7. Test an INCOMPATIBLE change (adding field without default)
curl -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{
    "schema": "{\"type\":\"record\",\"name\":\"UserEvent\",\"namespace\":\"com.kafka.schema.avro\",\"fields\":[{\"name\":\"userId\",\"type\":\"string\"},{\"name\":\"eventType\",\"type\":\"string\"},{\"name\":\"timestamp\",\"type\":\"long\"},{\"name\":\"requiredField\",\"type\":\"string\"}]}"
  }' \
  http://localhost:8081/compatibility/subjects/user-events-value/versions/latest
# Response: {"is_compatible": false}

# 8. Get schema by global ID
curl http://localhost:8081/schemas/ids/1

# 9. Change compatibility level for a subject
curl -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility": "FULL"}' \
  http://localhost:8081/config/user-events-value

# 10. Delete a subject (soft delete)
curl -X DELETE http://localhost:8081/subjects/user-events-value
# To hard delete, add ?permanent=true (after soft delete)
```

---

## Schema Evolution in Practice

### Evolution Scenario

```mermaid
graph LR
    subgraph "Schema Evolution Timeline"
        direction LR

        V1["v1 (Initial)<br/>userId: string<br/>eventType: string<br/>timestamp: long"]

        V2["v2 (Add optional field)<br/>userId: string<br/>eventType: string<br/>timestamp: long<br/>metadata: union(null,string) = null"]

        V3["v3 (Add more fields)<br/>userId: string<br/>eventType: string<br/>timestamp: long<br/>metadata: union(null,string) = null<br/>amount: union(null,double) = null<br/>tags: array(string) = []"]

        V1 -->|"BACKWARD compatible"| V2
        V2 -->|"BACKWARD compatible"| V3
    end
```

### What Happens During Evolution

**Scenario: Consumer on v3, reads data written with v1**

1. Consumer fetches schema ID from the message (e.g., ID=1 -> v1 schema)
2. Consumer uses its reader schema (v3) and the writer schema (v1) to deserialize
3. Fields present in both schemas are read normally (`userId`, `eventType`, `timestamp`)
4. Fields in v3 but not in v1 use their default values (`metadata`=null, `amount`=null, `tags`=[])
5. The consumer gets a fully populated v3 record -- no errors, no missing data

**Scenario: Consumer on v1, reads data written with v3 (forward compatibility)**

1. Consumer uses v1 reader schema and v3 writer schema
2. Fields present in both are read normally
3. Fields in v3 but not in v1 are ignored (metadata, amount, tags are skipped)
4. The consumer gets a valid v1 record

This is why FULL compatibility (both backward and forward) is the safest choice.

---

## Running the Examples

### Prerequisites
1. Kafka broker running on `localhost:9092`
2. Schema Registry running on `localhost:8081`
3. Create the required topic:
```bash
kafka-topics.sh --create --topic user-events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

### Testing

1. Start the application: `mvn spring-boot:run`
2. Send an event:
```bash
curl -X POST http://localhost:8080/api/schema/events \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-123",
    "eventType": "PURCHASE",
    "timestamp": 1711648800000,
    "metadata": "from mobile app",
    "amount": 49.99,
    "tags": ["electronics", "sale"]
  }'
```
3. Check schemas registered:
```bash
curl http://localhost:8081/subjects
```
4. View consumer logs in the application console for received messages.
