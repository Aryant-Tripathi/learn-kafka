package com.kafka.config;

import com.kafka.interceptor.ProducerLoggingInterceptor;
import com.kafka.model.OrderEvent;
import com.kafka.partitioner.CustomPartitioner;
import com.kafka.serializer.CustomSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Producer Configuration - Demonstrates multiple producer setups.
 *
 * This configuration class creates three distinct KafkaTemplate beans,
 * each tailored for a different use case:
 *
 * 1. stringKafkaTemplate   - For plain string messages (default)
 * 2. jsonKafkaTemplate     - For JSON-serialized objects using Spring's JsonSerializer
 * 3. customKafkaTemplate   - For OrderEvent objects using our custom serializer + partitioner
 *
 * Why multiple templates?
 * - Different serializers for different data types
 * - Different configurations (acks, batching) per use case
 * - Different partitioning strategies per topic
 *
 * Spring Boot auto-configures a default KafkaTemplate from application.yml,
 * but programmatic configuration gives full control and is often preferred
 * in production applications.
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // =========================================================================
    // Common producer properties shared across all producers
    // =========================================================================

    /**
     * Base configuration map with settings common to all producers.
     * Individual factories can override or extend these.
     */
    private Map<String, Object> commonProducerConfigs() {
        Map<String, Object> props = new HashMap<>();

        // -- Connection --
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // -- Reliability --
        // acks=all: wait for all in-sync replicas to acknowledge
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Enable idempotent producer: prevents duplicates on retries
        // Automatically sets: acks=all, retries=MAX_INT, max.in.flight<=5
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Retry up to 3 times (idempotence ensures no duplicates)
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        // Wait 100ms between retries
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);

        // Total time allowed for send including retries: 2 minutes
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);

        // -- Batching (balanced defaults) --
        // 32KB batch size (2x default for slightly better throughput)
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);

        // Wait up to 5ms for more records to fill the batch
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        // -- Compression --
        // Snappy: good compression ratio with low CPU overhead
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        // -- Buffer --
        // 32MB total buffer memory for all partitions
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);

        // Block for up to 60 seconds if buffer is full
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000);

        // -- Ordering --
        // Up to 5 in-flight requests (safe with idempotence enabled)
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        return props;
    }

    // =========================================================================
    // Producer 1: String Producer (simple key-value strings)
    // =========================================================================

    /**
     * ProducerFactory for String key-value messages.
     * Uses StringSerializer for both key and value.
     * Includes the logging interceptor for observability.
     */
    @Bean
    public ProducerFactory<String, String> stringProducerFactory() {
        Map<String, Object> props = commonProducerConfigs();

        // Serializers: String for both key and value
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Register our logging interceptor
        // Multiple interceptors can be comma-separated; they execute in order
        props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
                ProducerLoggingInterceptor.class.getName());

        // Client ID for broker-side identification and monitoring
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "string-producer");

        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * KafkaTemplate for sending string messages.
     * This is the primary template used by BasicProducer.
     */
    @Bean("stringKafkaTemplate")
    public KafkaTemplate<String, String> stringKafkaTemplate() {
        KafkaTemplate<String, String> template = new KafkaTemplate<>(stringProducerFactory());
        // Set default topic - used when calling sendDefault()
        template.setDefaultTopic("module02-basic-topic");
        return template;
    }

    // =========================================================================
    // Producer 2: JSON Producer (Spring's JsonSerializer)
    // =========================================================================

    /**
     * ProducerFactory for JSON-serialized objects.
     * Uses Spring Kafka's JsonSerializer which wraps Jackson ObjectMapper.
     *
     * JsonSerializer automatically:
     * - Serializes any POJO to JSON bytes
     * - Adds __TypeId__ header for type information (useful for deserialization)
     */
    @Bean
    public ProducerFactory<String, OrderEvent> jsonProducerFactory() {
        Map<String, Object> props = commonProducerConfigs();

        // Key: still String
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Value: Spring's JsonSerializer handles POJO -> JSON -> bytes
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // Add type information headers so the consumer knows the exact class
        // This is optional but helpful when using JsonDeserializer on the consumer side
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);

        props.put(ProducerConfig.CLIENT_ID_CONFIG, "json-producer");

        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * KafkaTemplate for sending JSON-serialized OrderEvent objects.
     * Used by JsonProducer.
     */
    @Bean("jsonKafkaTemplate")
    public KafkaTemplate<String, OrderEvent> jsonKafkaTemplate() {
        KafkaTemplate<String, OrderEvent> template = new KafkaTemplate<>(jsonProducerFactory());
        template.setDefaultTopic("module02-json-topic");
        return template;
    }

    // =========================================================================
    // Producer 3: Custom Serializer + Custom Partitioner
    // =========================================================================

    /**
     * ProducerFactory using our custom serializer and custom partitioner.
     *
     * This demonstrates:
     * - Custom serializer (CustomSerializer for OrderEvent)
     * - Custom partitioner (priority/bulk/default routing)
     * - How to wire custom components into the producer pipeline
     */
    @Bean
    public ProducerFactory<String, OrderEvent> customProducerFactory() {
        Map<String, Object> props = commonProducerConfigs();

        // Key: StringSerializer
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Value: Our custom serializer (see serializer/CustomSerializer.java)
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CustomSerializer.class);

        // Partitioner: Our custom partitioner (see partitioner/CustomPartitioner.java)
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, CustomPartitioner.class.getName());

        // Register the logging interceptor here too
        props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
                ProducerLoggingInterceptor.class.getName());

        props.put(ProducerConfig.CLIENT_ID_CONFIG, "custom-producer");

        return new DefaultKafkaProducerFactory<>(props);
    }

    /**
     * KafkaTemplate using custom serializer and partitioner.
     * Used by CustomPartitionerProducer.
     */
    @Bean("customKafkaTemplate")
    public KafkaTemplate<String, OrderEvent> customKafkaTemplate() {
        KafkaTemplate<String, OrderEvent> template = new KafkaTemplate<>(customProducerFactory());
        template.setDefaultTopic("module02-partitioned-topic");
        return template;
    }
}
