# Module 02 - Producers: Implementation Guide

## Table of Contents

1. [Spring Boot KafkaTemplate Deep Dive](#spring-boot-kafkatemplate-deep-dive)
2. [ProducerFactory Configuration](#producerfactory-configuration)
3. [Send Methods](#send-methods)
4. [Custom Serializer Implementation](#custom-serializer-implementation)
5. [Custom Partitioner Implementation](#custom-partitioner-implementation)
6. [Configuring acks, Retries, and Batching](#configuring-acks-retries-and-batching)
7. [Producer Interceptor Implementation](#producer-interceptor-implementation)
8. [Transactional Producer Setup](#transactional-producer-setup)
9. [Performance Tuning Tips](#performance-tuning-tips)

---

## Spring Boot KafkaTemplate Deep Dive

`KafkaTemplate` is Spring Kafka's high-level abstraction over the native `KafkaProducer`. It simplifies message sending and integrates with Spring's transaction management.

```mermaid
flowchart TD
    A["KafkaTemplate"] --> B["ProducerFactory"]
    B --> C["KafkaProducer\n(native client)"]
    C --> D["Serializer"]
    C --> E["Partitioner"]
    C --> F["RecordAccumulator"]
    F --> G["Sender Thread"]
    G --> H["Kafka Broker"]

    A --> I["ProducerListener\n(success/failure callbacks)"]
    A --> J["ProducerInterceptor"]
```

### Key features of KafkaTemplate:

- **Thread-safe**: One instance can be shared across your application
- **Auto-flush**: Flushes on `destroy()` (Spring lifecycle)
- **Metrics**: Integrates with Micrometer for producer metrics
- **Transactions**: Supports `executeInTransaction()` for exactly-once semantics
- **Routing**: `RoutingKafkaTemplate` can route to different producers based on topic pattern

### Creating a KafkaTemplate:

```java
@Bean
public KafkaTemplate<String, String> kafkaTemplate(
        ProducerFactory<String, String> producerFactory) {
    KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
    // Set a default topic (used with sendDefault())
    template.setDefaultTopic("default-topic");
    // Add a global ProducerListener for logging
    template.setProducerListener(new LoggingProducerListener<>());
    return template;
}
```

---

## ProducerFactory Configuration

`DefaultKafkaProducerFactory` creates and caches `KafkaProducer` instances.

```mermaid
flowchart TD
    A["@Configuration class"] --> B["producerConfigs()\nMap<String,Object>"]
    B --> C["DefaultKafkaProducerFactory\n<K,V>"]
    C --> D["KafkaTemplate<K,V>"]

    E["application.yml\nspring.kafka.producer.*"] --> |"Auto-config"| D

    F["Multiple ProducerFactory beans"] --> G["String Producer"]
    F --> H["JSON Producer"]
    F --> I["Avro-like Producer"]
```

### Programmatic configuration (full control):

```java
@Configuration
public class KafkaProducerConfig {

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return props;
    }

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

### Multiple ProducerFactory beans:

When you need different serializers or configs for different topics, create multiple factory/template beans with `@Qualifier`:

```java
@Bean("jsonProducerFactory")
public ProducerFactory<String, OrderEvent> jsonProducerFactory() {
    Map<String, Object> props = new HashMap<>(producerConfigs());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
    return new DefaultKafkaProducerFactory<>(props);
}

@Bean("jsonKafkaTemplate")
public KafkaTemplate<String, OrderEvent> jsonKafkaTemplate(
        @Qualifier("jsonProducerFactory") ProducerFactory<String, OrderEvent> factory) {
    return new KafkaTemplate<>(factory);
}
```

---

## Send Methods

### Overview of KafkaTemplate send methods:

```mermaid
flowchart LR
    subgraph "KafkaTemplate Send Methods"
        A["send(topic, value)"]
        B["send(topic, key, value)"]
        C["send(topic, partition, key, value)"]
        D["send(topic, partition, timestamp, key, value)"]
        E["send(ProducerRecord)"]
        F["send(Message<?>)"]
        G["sendDefault(value)"]
        H["sendDefault(key, value)"]
    end

    A --> R["CompletableFuture\n<SendResult<K,V>>"]
    B --> R
    C --> R
    D --> R
    E --> R
    F --> R
    G --> R
    H --> R
```

### Asynchronous send (default, non-blocking):

```java
// Simple send - returns a CompletableFuture
CompletableFuture<SendResult<String, String>> future =
    kafkaTemplate.send("my-topic", "key", "value");

// Add callbacks
future.whenComplete((result, ex) -> {
    if (ex == null) {
        RecordMetadata metadata = result.getRecordMetadata();
        log.info("Sent to partition={}, offset={}",
            metadata.partition(), metadata.offset());
    } else {
        log.error("Failed to send", ex);
    }
});
```

### Synchronous send (blocking):

```java
// Block and wait for the result
try {
    SendResult<String, String> result =
        kafkaTemplate.send("my-topic", "key", "value").get(10, TimeUnit.SECONDS);
    log.info("Offset: {}", result.getRecordMetadata().offset());
} catch (Exception e) {
    log.error("Synchronous send failed", e);
}
```

### Send with Spring Message:

```java
// Using Spring Messaging abstraction
Message<String> message = MessageBuilder
    .withPayload("my-value")
    .setHeader(KafkaHeaders.TOPIC, "my-topic")
    .setHeader(KafkaHeaders.KEY, "my-key")
    .setHeader("custom-header", "header-value")
    .build();

kafkaTemplate.send(message);
```

### sendDefault (uses default topic):

```java
kafkaTemplate.setDefaultTopic("default-events");
kafkaTemplate.sendDefault("key", "value");  // Sends to "default-events"
```

---

## Custom Serializer Implementation

```mermaid
flowchart TD
    A["OrderEvent\nJava Object"] --> B["CustomSerializer\nserialize()"]
    B --> C["ObjectMapper\nwriteValueAsBytes()"]
    C --> D["byte[]\nJSON bytes"]
    D --> E["Kafka Broker"]
```

### Steps to implement:

1. Implement `org.apache.kafka.common.serialization.Serializer<T>`
2. Handle null values (return null)
3. Add error handling with `SerializationException`
4. Configure in producer properties

See `serializer/CustomSerializer.java` in this module for the full implementation.

### Using with KafkaTemplate:

```java
Map<String, Object> props = new HashMap<>();
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CustomSerializer.class);
// OR with Spring's JsonSerializer:
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
```

---

## Custom Partitioner Implementation

```mermaid
flowchart TD
    A["ProducerRecord\nkey='priority-order-123'"] --> B["CustomPartitioner"]
    B --> C{"Key starts with\n'priority-'?"}
    C -- "Yes" --> D["Partition 0\n(dedicated priority partition)"]
    C -- "No" --> E["murmur2(key)\n% numPartitions"]
    E --> F["Partition N"]
```

### Steps to implement:

1. Implement `org.apache.kafka.clients.producer.Partitioner`
2. Implement `partition()` to return the target partition number
3. Implement `close()` for cleanup
4. Implement `configure()` to read custom configs

See `partitioner/CustomPartitioner.java` in this module.

### Registration:

```java
props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, CustomPartitioner.class);
```

---

## Configuring acks, Retries, and Batching

```mermaid
flowchart LR
    subgraph "Configuration Profile"
        direction TB
        A["High Throughput"]
        B["Low Latency"]
        C["High Durability"]
    end

    A --> A1["acks=1\nbatch.size=64KB\nlinger.ms=50\ncompression=lz4"]
    B --> B1["acks=1\nbatch.size=16KB\nlinger.ms=0\ncompression=none"]
    C --> C1["acks=all\nenable.idempotence=true\nmin.insync.replicas=2\nretries=MAX"]
```

### In application.yml:

```yaml
spring:
  kafka:
    producer:
      acks: all
      retries: 3
      properties:
        retry.backoff.ms: 1000
        delivery.timeout.ms: 120000
        batch.size: 32768
        linger.ms: 20
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
```

### Programmatic override:

```java
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);       // 64KB
props.put(ProducerConfig.LINGER_MS_CONFIG, 20);            // 20ms
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

---

## Producer Interceptor Implementation

```mermaid
sequenceDiagram
    participant App as Application
    participant Int as Interceptor
    participant Ser as Serializer
    participant Broker as Kafka Broker

    App->>Int: onSend(record)
    Note over Int: Modify record<br/>Add headers, log
    Int->>Ser: serialize(modifiedRecord)
    Ser->>Broker: send
    Broker-->>Int: onAcknowledgement(metadata, exception)
    Note over Int: Log result<br/>Update metrics
```

### Spring Boot registration:

```java
// In producer config
props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
    "com.kafka.interceptor.ProducerLoggingInterceptor");
```

### Spring Kafka alternative - ProducerListener:

```java
kafkaTemplate.setProducerListener(new ProducerListener<>() {
    @Override
    public void onSuccess(ProducerRecord record, RecordMetadata metadata) {
        log.info("Sent to {}:{}", metadata.topic(), metadata.partition());
    }

    @Override
    public void onError(ProducerRecord record, RecordMetadata metadata, Exception ex) {
        log.error("Send failed", ex);
    }
});
```

---

## Transactional Producer Setup

Kafka transactions enable exactly-once semantics across produce and consume operations.

```mermaid
sequenceDiagram
    participant App as Application
    participant KT as KafkaTemplate
    participant TM as Transaction Manager
    participant Broker as Kafka Broker

    App->>KT: executeInTransaction()
    KT->>TM: begin()
    TM->>Broker: InitProducerId (get PID + epoch)
    KT->>Broker: AddPartitionsToTxn
    KT->>Broker: Produce (within txn)
    KT->>Broker: Produce (within txn)

    alt Success
        TM->>Broker: EndTxn(COMMIT)
        Broker-->>App: Transaction committed
    else Failure
        TM->>Broker: EndTxn(ABORT)
        Broker-->>App: Transaction aborted
    end
```

### Configuration:

```java
@Bean
public ProducerFactory<String, String> transactionalProducerFactory() {
    DefaultKafkaProducerFactory<String, String> factory =
        new DefaultKafkaProducerFactory<>(producerConfigs());
    factory.setTransactionIdPrefix("tx-");  // Enables transactions
    return factory;
}

@Bean
public KafkaTransactionManager<String, String> kafkaTransactionManager(
        ProducerFactory<String, String> producerFactory) {
    return new KafkaTransactionManager<>(producerFactory);
}
```

### Usage:

```java
// Option 1: executeInTransaction
kafkaTemplate.executeInTransaction(operations -> {
    operations.send("topic-a", "key1", "value1");
    operations.send("topic-b", "key2", "value2");
    return true;
});

// Option 2: @Transactional annotation
@Transactional
public void sendTransactional(String key, String value) {
    kafkaTemplate.send("topic-a", key, value);
    kafkaTemplate.send("topic-b", key, value);
    // Both sends are committed atomically
}
```

---

## Performance Tuning Tips

```mermaid
flowchart TD
    A["Performance Goal"] --> B{"Throughput\nor Latency?"}

    B -- "Throughput" --> C["Increase batch.size\nIncrease linger.ms\nEnable compression\nIncrease buffer.memory"]
    B -- "Latency" --> D["linger.ms=0\nSmaller batch.size\nacks=1\nNo compression"]

    C --> E["Monitor:\n- record-send-rate\n- batch-size-avg\n- compression-rate"]
    D --> F["Monitor:\n- request-latency-avg\n- record-queue-time-avg"]
```

### Checklist:

| Tuning Area | Property | Throughput Setting | Latency Setting |
|------------|----------|-------------------|-----------------|
| Batching | `batch.size` | 64KB-128KB | 16KB (default) |
| Waiting | `linger.ms` | 20-100ms | 0 |
| Compression | `compression.type` | `lz4` or `zstd` | `none` |
| Buffer | `buffer.memory` | 64MB+ | 32MB (default) |
| Acks | `acks` | `1` | `1` |
| Parallelism | `max.in.flight.requests.per.connection` | `5` | `5` |
| Idempotence | `enable.idempotence` | `true` | `true` |

### Key Micrometer metrics to monitor:

- `kafka.producer.record.send.rate` - records/second
- `kafka.producer.batch.size.avg` - average batch size
- `kafka.producer.request.latency.avg` - average request latency
- `kafka.producer.record.queue.time.avg` - time records spend in accumulator
- `kafka.producer.buffer.available.bytes` - remaining buffer space

### Common pitfalls:

1. **Not closing the producer** - leads to data loss (unflushed records)
2. **Ignoring send failures** - always check the callback/future
3. **Too small buffer.memory** - causes `send()` to block under load
4. **acks=all without min.insync.replicas > 1** - false sense of safety
5. **Large messages without compression** - wastes bandwidth and broker storage
