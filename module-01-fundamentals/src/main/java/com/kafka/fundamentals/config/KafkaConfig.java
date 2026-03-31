package com.kafka.fundamentals.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Configuration for Module 01 - Fundamentals
 *
 * This class demonstrates how to programmatically configure Kafka producers
 * and consumers in Spring Boot. While Spring Boot auto-configuration handles
 * most of this via application.yml, defining beans explicitly gives you:
 *
 *   1. Full control over producer/consumer properties
 *   2. Ability to create multiple producer/consumer configurations
 *   3. Better understanding of what happens under the hood
 *
 * IMPORTANT: In a real project, you would typically rely on Spring Boot's
 * auto-configuration (via application.yml) for simple cases. Explicit bean
 * definitions are useful when you need multiple configurations or advanced tuning.
 *
 * For this module, we define beans explicitly for educational purposes.
 */
@Configuration
public class KafkaConfig {

    /**
     * The Kafka broker address(es), injected from application.yml.
     * In a multi-broker cluster, this would be a comma-separated list:
     * "broker1:9092,broker2:9092,broker3:9092"
     */
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ====================================================================
    // TOPIC CONFIGURATION
    // ====================================================================

    /**
     * Automatically create the topic when the application starts.
     *
     * TopicBuilder provides a fluent API to configure:
     *   - name: The topic name
     *   - partitions: Number of partitions (affects parallelism)
     *   - replicas: Replication factor (affects fault tolerance)
     *
     * Note: In production, topics are usually created by ops teams or
     * infrastructure-as-code tools, not by the application itself.
     * Auto-creation is convenient for development and learning.
     */
    @Bean
    public NewTopic fundamentalsTopic() {
        return TopicBuilder.name("fundamentals-topic")
                .partitions(3)         // 3 partitions for parallel consumption
                .replicas(1)           // 1 replica (single broker setup)
                .build();
    }

    // ====================================================================
    // PRODUCER CONFIGURATION
    // ====================================================================

    /**
     * ProducerFactory creates Kafka Producer instances.
     *
     * Each property controls a specific behavior:
     *
     * BOOTSTRAP_SERVERS_CONFIG: Initial broker(s) to connect to.
     *   The producer discovers the full cluster from these brokers.
     *
     * KEY_SERIALIZER_CLASS_CONFIG: Converts the message key (String)
     *   into bytes for transmission over the network.
     *
     * VALUE_SERIALIZER_CLASS_CONFIG: Converts the message value (String)
     *   into bytes. Later modules will use JsonSerializer or AvroSerializer.
     */
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();

        // Required: Kafka broker addresses
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Required: How to serialize the message key to bytes
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Required: How to serialize the message value to bytes
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Optional: Acknowledgment level (default is "1")
        // "0"   = fire-and-forget (no ack, fastest, risk of data loss)
        // "1"   = leader ack only (balanced -- default)
        // "all" = all in-sync replicas ack (safest, requires replication)
        configProps.put(ProducerConfig.ACKS_CONFIG, "1");

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * KafkaTemplate is the main interface for sending messages.
     *
     * It wraps the Kafka Producer and provides convenient methods:
     *   - send(topic, value)           -- send a message without a key
     *   - send(topic, key, value)      -- send with a key (for partitioning)
     *   - send(topic, partition, key, value) -- send to a specific partition
     *
     * KafkaTemplate is thread-safe and can be injected anywhere in your app.
     */
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // ====================================================================
    // CONSUMER CONFIGURATION
    // ====================================================================

    /**
     * ConsumerFactory creates Kafka Consumer instances.
     *
     * KEY_DESERIALIZER_CLASS_CONFIG: Converts bytes back to the key object.
     *   Must match the producer's KEY_SERIALIZER.
     *
     * VALUE_DESERIALIZER_CLASS_CONFIG: Converts bytes back to the value object.
     *   Must match the producer's VALUE_SERIALIZER.
     *
     * GROUP_ID_CONFIG: The consumer group this consumer belongs to.
     *   Consumers in the same group share the workload (each partition
     *   is consumed by exactly one consumer in the group).
     *
     * AUTO_OFFSET_RESET_CONFIG: What to do when no committed offset exists:
     *   "earliest" = start from the beginning of the topic
     *   "latest"   = start from the latest message (skip history)
     */
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();

        // Required: Kafka broker addresses
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Required: Consumer group ID
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, "fundamentals-group");

        // Required: How to deserialize the message key from bytes
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Required: How to deserialize the message value from bytes
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Optional: Start reading from the earliest message if no offset exists
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        return new DefaultKafkaConsumerFactory<>(configProps);
    }

    /**
     * ConcurrentKafkaListenerContainerFactory creates the containers that
     * host @KafkaListener methods.
     *
     * A "container" manages the consumer lifecycle:
     *   - Creates a consumer thread
     *   - Continuously polls Kafka for new messages
     *   - Deserializes messages
     *   - Invokes your @KafkaListener method
     *   - Commits offsets
     *
     * "Concurrent" means it can run multiple consumer threads in parallel
     * (one per partition), controlled by setConcurrency().
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        // Set the consumer factory that creates consumer instances
        factory.setConsumerFactory(consumerFactory());

        // Optional: Number of concurrent consumer threads.
        // Each thread processes messages from one or more partitions.
        // Set this to the number of partitions for maximum parallelism.
        // Default is 1 (single-threaded).
        // factory.setConcurrency(3);

        return factory;
    }
}
