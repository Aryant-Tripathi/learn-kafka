# Module 08 - Schema Registry & Serialization: Questions

## Conceptual Questions

### Q1: Why Schema Registry?
**What problems does Schema Registry solve? What would happen if you used JSON without any schema management?**

<details>
<summary>Answer</summary>

Schema Registry solves:
1. **Schema contract enforcement**: Ensures producers and consumers agree on message format
2. **Schema evolution**: Provides rules for safely changing schemas over time
3. **Validation**: Rejects incompatible schema changes before they reach Kafka
4. **Documentation**: The schema itself serves as documentation for the data format
5. **Efficient serialization**: Avro binary format is more compact than JSON

Without schema management, JSON messages can:
- Have fields silently added, removed, or changed, breaking consumers
- Contain typos in field names that go undetected until runtime
- Grow inconsistent across producers (different teams may use different field names for the same concept)
- Lack documentation about what fields exist, their types, and whether they are required
</details>

### Q2: Compatibility Modes
**Explain the difference between BACKWARD, FORWARD, and FULL compatibility. Which one would you choose for a production system and why?**

<details>
<summary>Answer</summary>

- **BACKWARD**: New schema can read data written with the old schema. You can add fields with defaults or remove fields. Consumers must be upgraded first.
- **FORWARD**: Old schema can read data written with the new schema. You can remove fields with defaults or add fields. Producers can be upgraded first.
- **FULL**: Both backward AND forward compatible. Only changes that are safe in both directions are allowed (add/remove fields that have defaults).

For production, **FULL_TRANSITIVE** is recommended because:
- It is the safest mode -- any version can read any other version
- It avoids the need to coordinate upgrade order between producers and consumers
- The "transitive" variant checks against ALL previous versions, not just the immediately previous one
- The trade-off is that it is the most restrictive, but this restriction prevents data compatibility issues
</details>

### Q3: Wire Format
**Describe the wire format used by Schema Registry serializers. Why is the schema ID included in every message instead of the full schema?**

<details>
<summary>Answer</summary>

Wire format: `[0x0 magic byte][4-byte schema ID][serialized payload]`

The schema ID is used instead of the full schema because:
1. **Space efficiency**: A 4-byte integer is vastly smaller than the full schema JSON (which could be kilobytes)
2. **Network efficiency**: Including the full schema in every message would dramatically increase message size
3. **Indirection**: The schema ID acts as a pointer to the full schema stored in Schema Registry
4. **Caching**: Consumers cache the ID-to-schema mapping, so Schema Registry is only queried once per unique schema ID
5. **Versioning**: The ID uniquely identifies a specific version of a schema, enabling precise deserialization

The magic byte (0x0) identifies this as a Schema Registry-serialized message (vs. plain bytes).
</details>

### Q4: Avro vs Protobuf vs JSON Schema
**Compare Avro, Protobuf, and JSON Schema. When would you choose each?**

<details>
<summary>Answer</summary>

| Aspect | Avro | Protobuf | JSON Schema |
|--------|------|----------|-------------|
| **Format** | Binary | Binary | Text (JSON) |
| **Schema in payload** | No (ID only) | No (ID only) | Yes (or reference) |
| **Size** | Small | Smallest | Largest |
| **Speed** | Fast | Fastest | Slowest |
| **Evolution** | Excellent | Good | Limited |
| **Readability** | Not human-readable | Not human-readable | Human-readable |
| **Language support** | Java-centric (but multi-lang) | Excellent multi-lang | Universal |

Choose:
- **Avro**: Default choice for Kafka. Best schema evolution support, compact, well-integrated with the Kafka ecosystem (Confluent tools, Kafka Connect, ksqlDB).
- **Protobuf**: When you have a gRPC-heavy architecture, need the smallest payloads, or work across many languages.
- **JSON Schema**: When human readability is important (debugging, logging), teams are already on JSON, or you need minimal tooling changes.
</details>

### Q5: Subject Naming Strategies
**What are the three subject naming strategies? When would you use RecordNameStrategy instead of the default TopicNameStrategy?**

<details>
<summary>Answer</summary>

1. **TopicNameStrategy** (default): Subject = `<topic>-key` / `<topic>-value`. One schema per topic.
2. **RecordNameStrategy**: Subject = `<fully-qualified-record-name>`. Schema versioned by record type.
3. **TopicRecordNameStrategy**: Subject = `<topic>-<fully-qualified-record-name>`. Per-topic, per-record versioning.

Use **RecordNameStrategy** when:
- A single topic contains multiple event types (e.g., a `user-events` topic with `UserCreated`, `UserUpdated`, `UserDeleted` records)
- You want each event type to evolve independently
- You are building an event-sourcing system where different aggregate events share a topic

The trade-off is that compatibility checks are per record type, not per topic. A topic with RecordNameStrategy can have incompatible schemas for different record types coexisting, which can complicate consumer logic.
</details>

### Q6: Schema Evolution Safety
**You have a schema with fields {name: string, email: string} and BACKWARD compatibility. Which of these changes would be accepted and which rejected? Explain why for each.**
1. Add field `age: int` (no default)
2. Add field `age: int` with default 0
3. Remove field `email`
4. Change `name` from `string` to `int`
5. Add field `nickname: union(null, string)` with default null

<details>
<summary>Answer</summary>

1. **REJECTED**: Adding a field without a default breaks backward compatibility. A consumer with the new schema reading old data (which lacks `age`) would not know what value to use.

2. **ACCEPTED**: Adding a field with a default is backward compatible. Old data missing `age` will use the default value 0.

3. **ACCEPTED**: Removing a field is backward compatible. The new schema simply ignores the `email` field in old data. (Note: this would be rejected under FORWARD or FULL compatibility because old consumers would not find the removed field in new data.)

4. **REJECTED**: Changing a field's type is never compatible. Old data has `name` as a string; the new schema expects an int and cannot convert.

5. **ACCEPTED**: Adding a nullable union field with default null is backward compatible. This is the recommended pattern for adding optional fields.
</details>

### Q7: Schema Caching
**How do Schema Registry serializers and deserializers handle caching? What happens if Schema Registry goes down after your application has been running for a while?**

<details>
<summary>Answer</summary>

**Caching behavior:**
- **Serializer**: Caches schema -> schema ID mapping. After the first message with a given schema, it does not contact Schema Registry again for that schema.
- **Deserializer**: Caches schema ID -> schema mapping. After seeing a schema ID once, subsequent messages with the same ID are deserialized using the cached schema.

**If Schema Registry goes down:**
- **Existing producers**: Continue working fine if they are still sending messages with the same schema (already cached). They will fail only if they try to register a NEW schema.
- **Existing consumers**: Continue working fine for messages with schema IDs they have already seen (cached). They will fail if they encounter a message with a NEW, unseen schema ID.
- **New producers/consumers**: Will fail on startup because they cannot register or fetch schemas.

This means Schema Registry is not in the critical path for steady-state operation, but IS required for schema changes and cold starts.
</details>

### Q8: Schema Registry High Availability
**How would you deploy Schema Registry for high availability? What happens during a leader failover?**

<details>
<summary>Answer</summary>

**Deployment:**
- Run multiple Schema Registry instances (e.g., 3) behind a load balancer
- All instances share the same Kafka cluster and `_schemas` topic
- One instance is elected as the **leader** (handles writes); followers handle reads
- Use `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS` to point to the Kafka cluster

**Leader failover:**
- When the leader goes down, a new leader is elected automatically
- The election uses the `_schemas` topic (Kafka-based coordination)
- During failover, write operations (register schema, update compatibility) temporarily fail
- Read operations continue to work on follower instances
- After a new leader is elected, all operations resume
- Client-side schema caching minimizes the impact of brief Schema Registry outages
</details>

---

## Hands-On Questions

### H1: Register and Evolve a Schema
**Using curl commands against the Schema Registry REST API:**
1. Register a schema for subject `product-value` with fields: `id` (string), `name` (string), `price` (double)
2. Verify the schema was registered and note the schema ID
3. Test compatibility of adding a `category` field (string, no default)
4. Fix the `category` field to be compatible and register it as v2
5. Verify both versions exist

<details>
<summary>Hint</summary>

Step 3 will fail because adding a field without a default is not backward compatible. In step 4, change `category` to a union with null and a default: `{"name": "category", "type": ["null", "string"], "default": null}`.
</details>

### H2: Configure Multi-Schema Topic
**Set up a topic `domain-events` that can contain multiple event types (UserCreated, OrderPlaced, PaymentProcessed). Configure the appropriate subject naming strategy and register schemas for each event type.**

<details>
<summary>Hint</summary>

Use `RecordNameStrategy` so each event type gets its own subject. Configure the producer with `value.subject.name.strategy=io.confluent.kafka.serializers.subject.RecordNameStrategy`. Register each schema under its fully qualified name.
</details>

### H3: Build an Avro Producer/Consumer
**Create a Spring Boot application that:**
1. Defines an Avro schema for `InventoryUpdate` (productId, quantity, warehouseId, timestamp)
2. Produces `InventoryUpdate` messages to an `inventory-updates` topic using KafkaAvroSerializer
3. Consumes messages and logs each update
4. Verify the schema appears in Schema Registry after the first message is sent

<details>
<summary>Hint</summary>

Use the avro-maven-plugin to generate Java classes from the .avsc file. Configure the producer with `KafkaAvroSerializer` and `schema.registry.url`. Set `specific.avro.reader=true` on the consumer to deserialize into the generated class.
</details>

### H4: Schema Compatibility Testing
**Write a script (bash or Java) that:**
1. Registers an initial schema v1
2. Tests 5 different schema modifications against the registry
3. Reports which changes are compatible and which are not
4. For incompatible changes, explains WHY they fail

<details>
<summary>Hint</summary>

Use the `/compatibility/subjects/{subject}/versions/latest` endpoint. Test: adding field with default, adding field without default, removing field, changing type, renaming field.
</details>

### H5: Dead Letter Queue for Schema Errors
**Modify the consumer from H3 to handle deserialization errors by:**
1. Catching schema-related exceptions
2. Sending the raw bytes to a `inventory-updates-dlq` topic
3. Logging the error with the schema ID and error details
4. Continuing to process subsequent messages

<details>
<summary>Hint</summary>

Configure a custom `ErrorHandler` or `CommonErrorHandler` in the consumer factory. Use `DeadLetterPublishingRecoverer` from spring-kafka to route failed records to the DLQ topic.
</details>

---

## Challenge Problems

### C1: Schema Migration Tool
**Build a CLI tool that:**
1. Exports all schemas from one Schema Registry instance (including versions and compatibility settings)
2. Imports them into another Schema Registry instance (e.g., for environment promotion: dev -> staging -> prod)
3. Validates compatibility at each step
4. Provides a dry-run mode that reports what would change without making modifications
5. Handles conflicts (schema already exists with different content)

### C2: Multi-Format Topic Consumer
**Design and implement a consumer that can handle a topic containing mixed serialization formats:**
- Some messages are Avro-serialized (magic byte 0x0)
- Some messages are plain JSON (no magic byte)
- Some messages are Protobuf-serialized (magic byte 0x0 but different schema type)

The consumer should:
1. Detect the format by inspecting the first byte
2. Route to the appropriate deserializer
3. Normalize all messages into a common internal format
4. Handle errors gracefully for each format independently

### C3: Schema Registry Performance Testing
**Design a performance test that measures:**
1. Schema registration latency (cold vs. cached)
2. Serialization throughput with different schema complexities (5 fields vs 50 fields vs nested records)
3. Deserialization throughput (specific record vs. generic record)
4. Impact of Schema Registry being on a different network (add artificial latency)
5. Cache effectiveness: measure the number of actual REST calls vs. total serialize/deserialize operations

**Present results as a report with graphs showing the relationship between schema complexity and performance.**
