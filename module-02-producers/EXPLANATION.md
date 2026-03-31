# Module 02 - Producers Deep Dive

## Table of Contents

1. [Producer Architecture and Lifecycle](#producer-architecture-and-lifecycle)
2. [Internal Message Flow](#internal-message-flow)
3. [Serialization](#serialization)
4. [Partitioning Strategies](#partitioning-strategies)
5. [RecordAccumulator and Batching](#recordaccumulator-and-batching)
6. [Sender Thread and Network I/O](#sender-thread-and-network-io)
7. [Acknowledgments (acks)](#acknowledgments-acks)
8. [Retries and Delivery Guarantees](#retries-and-delivery-guarantees)
9. [Idempotent Producer](#idempotent-producer)
10. [Ordering Guarantees](#ordering-guarantees)
11. [Compression](#compression)
12. [Buffer Memory Management](#buffer-memory-management)
13. [Producer Interceptors](#producer-interceptors)
14. [Error Handling](#error-handling)

---

## Producer Architecture and Lifecycle

A Kafka Producer is responsible for publishing records to Kafka topics. Its lifecycle follows four key stages:

1. **Create** - Instantiate with configuration properties
2. **Send** - Submit records (asynchronous by default)
3. **Flush** - Force all buffered records to be sent
4. **Close** - Release all resources, flush remaining records

```java
// Lifecycle in code
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

KafkaProducer<String, String> producer = new KafkaProducer<>(props); // 1. CREATE
producer.send(new ProducerRecord<>("topic", "key", "value"));        // 2. SEND
producer.flush();                                                     // 3. FLUSH
producer.close();                                                     // 4. CLOSE
```

**Important:** `close()` is blocking and will wait for all in-flight requests to complete. Always call it in a `finally` block or use try-with-resources.

---

## Internal Message Flow

When you call `producer.send()`, the message goes through a sophisticated pipeline before reaching the broker.

```mermaid
flowchart LR
    A["producer.send()"] --> B["Interceptors\n(onSend)"]
    B --> C["Serializer\n(key + value)"]
    C --> D["Partitioner\n(assign partition)"]
    D --> E["RecordAccumulator\n(batch by partition)"]
    E --> F["Sender Thread\n(background I/O)"]
    F --> G["Kafka Broker"]
    G --> H["Acknowledgment"]
    H --> I["Callback / Future"]
```

### Step-by-step breakdown:

| Step | Component | What Happens |
|------|-----------|-------------|
| 1 | **Interceptors** | `onSend()` is called; can modify the record before serialization |
| 2 | **Serializer** | Key and Value are serialized to byte arrays |
| 3 | **Partitioner** | Determines which partition the record goes to |
| 4 | **RecordAccumulator** | Appends record to a batch for the target partition |
| 5 | **Sender Thread** | Background thread picks up full batches and sends them |
| 6 | **Broker** | Writes to partition log, replicates to followers |
| 7 | **Ack/Callback** | Broker acknowledges; producer invokes callback |

---

## Serialization

Kafka stores everything as **byte arrays**. Serializers convert your Java objects into bytes.

### Built-in Serializers

| Serializer | Class | Use Case |
|-----------|-------|----------|
| String | `StringSerializer` | Most common; text-based messages |
| Integer | `IntegerSerializer` | Numeric keys or values |
| Long | `LongSerializer` | Timestamps, IDs |
| ByteArray | `ByteArraySerializer` | Pre-serialized data |
| ByteBuffer | `ByteBufferSerializer` | NIO buffer data |

### JSON Serialization

Spring Kafka provides `JsonSerializer` which uses Jackson internally:

```java
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
```

Under the hood, `JsonSerializer`:
1. Uses an `ObjectMapper` to convert your POJO to JSON string
2. Converts the JSON string to UTF-8 bytes
3. Optionally adds type information headers for deserialization

### Custom Serializer

Implement `org.apache.kafka.common.serialization.Serializer<T>`:

```java
public class OrderEventSerializer implements Serializer<OrderEvent> {
    private ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, OrderEvent data) {
        if (data == null) return null;
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new SerializationException("Error serializing OrderEvent", e);
        }
    }
}
```

**When to write a custom serializer:**
- You need a compact binary format (Protobuf, Thrift, MessagePack)
- You want to add encryption/compression at serialization time
- You need strict schema validation before sending

---

## Partitioning Strategies

The partitioner decides which partition a record is sent to. This is critical for ordering, load balancing, and data locality.

```mermaid
flowchart TD
    A["ProducerRecord"] --> B{"Key is null?"}
    B -- "Yes (Kafka < 2.4)" --> C["Round-Robin\nPartitioner"]
    B -- "Yes (Kafka >= 2.4)" --> D["Sticky\nPartitioner"]
    B -- "No" --> E["Default Partitioner\nmurmur2(key) % numPartitions"]
    C --> F["Partition Assigned"]
    D --> F
    E --> F
```

### Default Partitioner (Murmur2 Hash)

When a key is provided, Kafka uses:
```
partition = murmur2(keyBytes) % numPartitions
```

- **Guarantee:** Same key always goes to the same partition (as long as partition count doesn't change)
- **Use case:** Ordering per key (e.g., all events for order-123 go to partition 5)

### Round-Robin Partitioner

- Cycles through partitions one by one
- Provides even distribution
- **No ordering guarantee** for keyed messages
- Used in older Kafka versions when key is null

### Sticky Partitioner (Default since Kafka 2.4)

- When key is null, sticks to one partition until the batch is full or `linger.ms` expires
- Then switches to the next partition
- **Benefit:** Better batching efficiency, reduces the number of small batches
- Significantly improves throughput for null-key scenarios

### Custom Partitioner

Implement `org.apache.kafka.clients.producer.Partitioner`:

```java
public class CustomPartitioner implements Partitioner {
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {
        // Your custom logic here
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();
        // Example: route "priority" keys to partition 0
        if (key != null && key.toString().startsWith("priority")) {
            return 0;
        }
        return Math.abs(Utils.murmur2(keyBytes)) % numPartitions;
    }
}
```

**When to use a custom partitioner:**
- Certain keys need dedicated partitions (priority routing)
- You want geographic partitioning
- You need weighted distribution across partitions

---

## RecordAccumulator and Batching

The RecordAccumulator is an internal buffer that groups records by topic-partition into batches before sending.

```mermaid
flowchart TD
    subgraph RecordAccumulator
        direction TB
        A["Topic-A, Partition-0\n[Record1, Record2, Record3]"]
        B["Topic-A, Partition-1\n[Record4, Record5]"]
        C["Topic-B, Partition-0\n[Record6]"]
    end

    D["Sender Thread"] --> |"Picks full batches\nor linger.ms expired"| RecordAccumulator
    D --> E["Broker"]
```

### Key Configuration Properties

| Property | Default | Description |
|----------|---------|-------------|
| `batch.size` | 16384 (16KB) | Maximum size of a single batch in bytes |
| `linger.ms` | 0 | How long to wait for more records before sending a batch |

### How batching works:

1. A record arrives at the accumulator
2. It is appended to the batch for its target partition
3. A batch is sent when **either**:
   - The batch reaches `batch.size` bytes, **OR**
   - `linger.ms` time has elapsed since the first record was added to the batch
4. If `linger.ms=0` (default), the sender thread sends immediately (but can still batch if records arrive fast enough)

### Tuning batching:

```properties
# High-throughput configuration
batch.size=65536          # 64KB batches
linger.ms=20              # Wait up to 20ms to fill batches

# Low-latency configuration
batch.size=16384          # 16KB (default)
linger.ms=0               # Send immediately
```

**Trade-off:** Larger batches and longer linger = higher throughput but higher latency per message.

---

## Sender Thread and Network I/O

The Sender is a background daemon thread that:

1. Reads batches from the RecordAccumulator
2. Groups batches by broker (leader of the target partition)
3. Creates `ProduceRequest` objects
4. Sends requests over the network using `NetworkClient`
5. Handles responses and invokes callbacks

Key points:
- There is exactly **one** Sender thread per `KafkaProducer` instance
- It runs in an infinite loop until `close()` is called
- It manages connections to all brokers the producer needs
- It handles request/response correlation

---

## Acknowledgments (acks)

The `acks` configuration controls how many broker acknowledgments the producer requires before considering a send successful.

```mermaid
flowchart TD
    subgraph "acks=0 (Fire and Forget)"
        A1["Producer"] --> |"Send"| B1["Leader"]
        A1 --> |"No wait"| C1["Next message"]
    end

    subgraph "acks=1 (Leader Only)"
        A2["Producer"] --> |"Send"| B2["Leader"]
        B2 --> |"Written to\nleader log"| A2
        B2 -.-> |"Replicate\n(async)"| D2["Follower 1"]
        B2 -.-> |"Replicate\n(async)"| E2["Follower 2"]
    end

    subgraph "acks=all / acks=-1 (All ISR)"
        A3["Producer"] --> |"Send"| B3["Leader"]
        B3 --> |"Replicate"| D3["Follower 1"]
        B3 --> |"Replicate"| E3["Follower 2"]
        D3 --> |"Ack"| B3
        E3 --> |"Ack"| B3
        B3 --> |"All ISR\nconfirmed"| A3
    end
```

### Comparison

| Setting | Durability | Throughput | Latency | Data Loss Risk |
|---------|-----------|------------|---------|----------------|
| `acks=0` | None | Highest | Lowest | High - leader crash loses data |
| `acks=1` | Leader only | High | Low | Medium - leader crash before replication |
| `acks=all` | Full ISR | Lower | Higher | Lowest - requires all ISR to confirm |

### Best practices:

- **`acks=0`**: Use for metrics/logs where some loss is acceptable
- **`acks=1`**: Good default for most use cases
- **`acks=all`**: Use with `min.insync.replicas=2` for critical data (financial transactions, orders)

**Important:** `acks=all` with `min.insync.replicas=1` is effectively the same as `acks=1`.

---

## Retries and Delivery Guarantees

When a send fails (network error, leader election, etc.), the producer can automatically retry.

| Property | Default | Description |
|----------|---------|-------------|
| `retries` | 2147483647 (MAX_INT) | Maximum number of retry attempts |
| `retry.backoff.ms` | 100 | Time to wait between retries |
| `delivery.timeout.ms` | 120000 (2 min) | Total time for a send (including retries) |

### How retries work:

```
Total delivery time = time_for_send_1 + retry.backoff.ms + time_for_send_2 + ...
Must be <= delivery.timeout.ms
```

```mermaid
flowchart LR
    A["send()"] --> B["Attempt 1"]
    B -- "Fail" --> C["Wait\nretry.backoff.ms"]
    C --> D["Attempt 2"]
    D -- "Fail" --> E["Wait\nretry.backoff.ms"]
    E --> F["Attempt N"]
    F -- "Success" --> G["Callback\n(success)"]
    F -- "delivery.timeout.ms\nexceeded" --> H["Callback\n(failure)"]
```

### Retryable vs Non-retryable Errors

| Retryable | Non-retryable |
|-----------|--------------|
| `NOT_LEADER_OR_FOLLOWER` | `RECORD_TOO_LARGE` |
| `REQUEST_TIMED_OUT` | `INVALID_TOPIC_EXCEPTION` |
| `NETWORK_EXCEPTION` | `TOPIC_AUTHORIZATION_FAILED` |
| `NOT_ENOUGH_REPLICAS` | `UNSUPPORTED_FOR_MESSAGE_FORMAT` |

---

## Idempotent Producer

An idempotent producer ensures that **retries do not result in duplicate messages**.

### How it works:

1. The broker assigns the producer a **Producer ID (PID)** on initialization
2. Each message gets a **sequence number** per partition
3. The broker tracks the latest sequence number per PID per partition
4. If a retry arrives with a sequence number the broker has already seen, it is **deduplicated**

```mermaid
sequenceDiagram
    participant P as Producer (PID=5)
    participant B as Broker (Partition 0)

    P->>B: Send Record (seq=0)
    B-->>P: Ack (seq=0 written)

    P->>B: Send Record (seq=1)
    Note over B: Network timeout
    B--xP: Ack lost

    P->>B: Retry Record (seq=1)
    Note over B: seq=1 already seen,<br/>deduplicate
    B-->>P: Ack (seq=1, no duplicate)

    P->>B: Send Record (seq=2)
    B-->>P: Ack (seq=2 written)
```

### Enabling idempotence:

```properties
enable.idempotence=true    # Enabled by default since Kafka 3.0

# These are automatically set when idempotence is enabled:
acks=all
retries=MAX_INT
max.in.flight.requests.per.connection=5  # (or less)
```

**Important:** Idempotence is scoped to a single producer session. If the producer restarts, it gets a new PID and sequence numbers reset.

---

## Ordering Guarantees

### max.in.flight.requests.per.connection

This controls how many unacknowledged requests can be in-flight per broker connection.

| Value | Ordering | Throughput |
|-------|----------|-----------|
| 1 | Strict ordering guaranteed | Lowest (one request at a time) |
| 5 (default) | Ordering guaranteed only with idempotence enabled | Good balance |
| >5 | No ordering guarantee even with idempotence | Highest |

### Why ordering can break without idempotence:

```
Request 1 (seq=0) --> FAILS (will retry)
Request 2 (seq=1) --> SUCCEEDS
Request 1 (seq=0) --> RETRY SUCCEEDS

Result in partition: [seq=1, seq=0]  <-- OUT OF ORDER!
```

### Safe configurations for strict ordering:

**Option A (recommended):** Idempotent producer
```properties
enable.idempotence=true
max.in.flight.requests.per.connection=5  # up to 5 is safe with idempotence
```

**Option B:** Without idempotence
```properties
max.in.flight.requests.per.connection=1  # only 1 in-flight request, lower throughput
```

---

## Compression

Kafka supports message compression at the producer level. Compression is applied per **batch**, not per message.

| Algorithm | Compression Ratio | CPU Usage | Speed | Best For |
|-----------|-------------------|-----------|-------|----------|
| `none` | 1x (no compression) | None | Fastest | Low CPU environments |
| `gzip` | Best (highest ratio) | Highest | Slowest | Archival, bandwidth-constrained |
| `snappy` | Good | Low | Fast | General purpose, Google-developed |
| `lz4` | Good | Lowest | Fastest | High-throughput, low-latency |
| `zstd` | Best (close to gzip) | Medium | Fast | Best overall trade-off (Kafka 2.1+) |

### Configuration:

```properties
compression.type=snappy
```

### When to use compression:

- **Always recommended** when network bandwidth is a bottleneck
- JSON/text messages compress very well (70-80% reduction)
- Binary/already-compressed data benefits less
- `zstd` is generally the best choice for modern Kafka clusters
- `lz4` if you need minimal CPU overhead

### Broker-side consideration:

If the broker is configured with `compression.type=producer` (default), it stores messages in the compressed format the producer sent. This means consumers decompress, saving broker disk I/O.

---

## Buffer Memory Management

| Property | Default | Description |
|----------|---------|-------------|
| `buffer.memory` | 33554432 (32MB) | Total memory the producer can use for buffering |
| `max.block.ms` | 60000 (60s) | How long `send()` blocks when buffer is full |

### What happens when the buffer is full:

1. `send()` is called but the RecordAccumulator buffer is full
2. The `send()` call **blocks** (even though it's normally async)
3. It waits up to `max.block.ms` for space to free up
4. If no space frees up, a `TimeoutException` is thrown

### Tuning:

```properties
# High-throughput producer with large buffer
buffer.memory=67108864       # 64MB
max.block.ms=120000          # Wait up to 2 minutes

# Low-memory environment
buffer.memory=16777216       # 16MB
max.block.ms=5000            # Fail fast (5 seconds)
```

---

## Producer Interceptors

Interceptors allow you to hook into the producer pipeline for cross-cutting concerns like logging, metrics, or header injection.

Implement `org.apache.kafka.clients.producer.ProducerInterceptor<K, V>`:

```java
public class LoggingInterceptor implements ProducerInterceptor<String, String> {

    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        // Called before serialization - can modify the record
        log.info("Sending to topic={}, partition={}", record.topic(), record.partition());
        return record;  // return modified or original record
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        // Called when broker acknowledges (or fails) - runs in producer I/O thread
        if (exception != null) {
            log.error("Send failed", exception);
        }
    }

    @Override
    public void close() {
        // Cleanup resources
    }

    @Override
    public void configure(Map<String, ?> configs) {
        // Read configuration
    }
}
```

### Interceptor vs Callback

| Feature | Interceptor | Callback |
|---------|------------|----------|
| Scope | Global (all sends) | Per-send |
| Can modify record | Yes (`onSend`) | No |
| Configuration | Producer property | `send()` parameter |
| Multiple | Yes (chained) | One per send |

---

## Error Handling

### Synchronous error handling (blocking):

```java
try {
    RecordMetadata metadata = producer.send(record).get(); // blocks
    log.info("Sent to partition={}, offset={}", metadata.partition(), metadata.offset());
} catch (ExecutionException e) {
    if (e.getCause() instanceof RetriableException) {
        // Kafka already retried and exhausted retries
        log.error("Retriable error exhausted", e);
    } else {
        // Non-retriable error
        log.error("Fatal producer error", e);
    }
}
```

### Asynchronous error handling (non-blocking):

```java
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        log.error("Async send failed for key={}", record.key(), exception);
        // Handle: dead letter queue, metric increment, alert, etc.
    } else {
        log.info("Sent to {}:{} at offset {}",
            metadata.topic(), metadata.partition(), metadata.offset());
    }
});
```

### Common error scenarios and solutions:

| Error | Cause | Solution |
|-------|-------|---------|
| `TimeoutException` | Buffer full or broker unreachable | Increase `buffer.memory`, `max.block.ms`, check broker health |
| `RecordTooLargeException` | Message exceeds `max.request.size` | Increase `max.request.size` and broker's `message.max.bytes` |
| `SerializationException` | Serializer failed | Fix data format, add null checks |
| `AuthorizationException` | No permission to write | Fix ACLs |
| `NotEnoughReplicasException` | ISR below `min.insync.replicas` | Wait for replicas to catch up or reduce `min.insync.replicas` |

---

## Reference

- [Apache Kafka Producer Configs](https://kafka.apache.org/documentation/#producerconfigs)
- [KafkaProducer Javadoc](https://kafka.apache.org/37/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
- [Spring Kafka Reference - Sending Messages](https://docs.spring.io/spring-kafka/reference/kafka/sending-messages.html)
