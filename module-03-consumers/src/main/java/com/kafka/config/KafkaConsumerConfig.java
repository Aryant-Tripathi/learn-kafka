package com.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.Map;

/**
 * =============================================================================
 * Kafka Consumer Configuration
 * =============================================================================
 *
 * This class creates multiple ConsumerFactory and ListenerContainerFactory beans,
 * each tailored for a different consumption pattern:
 *
 *   1. Default factory     - auto-commit disabled, manual_immediate ack mode
 *   2. Batch factory       - processes all records from a single poll() at once
 *   3. Manual-commit factory - explicit offset control via Acknowledgment
 *
 * KEY CONCEPTS:
 *
 * ConsumerFactory
 *   - Creates Kafka Consumer instances with the specified configuration.
 *   - Think of it as a "template" for building consumers.
 *
 * ConcurrentKafkaListenerContainerFactory
 *   - Wraps a ConsumerFactory and adds Spring-specific behavior:
 *     concurrency, ack mode, error handling, batch vs. single record, etc.
 *   - Each @KafkaListener can reference a specific factory by name
 *     via the `containerFactory` attribute.
 *
 * Why multiple factories?
 *   Different consumers may need different trade-offs:
 *     - A logging consumer is fine with auto-commit (simple, lossy).
 *     - An order-processing consumer needs manual commit (at-least-once).
 *     - A metrics aggregator benefits from batch processing (throughput).
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // =========================================================================
    // Topic Creation (auto-created on startup for demo convenience)
    // =========================================================================

    @Bean
    public NewTopic basicTopic(@Value("${app.kafka.topics.basic}") String topicName) {
        return TopicBuilder.name(topicName)
                .partitions(3)      // 3 partitions to demonstrate consumer group balancing
                .replicas(1)        // 1 replica (single-broker dev setup)
                .build();
    }

    @Bean
    public NewTopic batchTopic(@Value("${app.kafka.topics.batch}") String topicName) {
        return TopicBuilder.name(topicName).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic manualTopic(@Value("${app.kafka.topics.manual}") String topicName) {
        return TopicBuilder.name(topicName).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic groupDemoTopic(@Value("${app.kafka.topics.group-demo}") String topicName) {
        return TopicBuilder.name(topicName).partitions(6).replicas(1).build();
        // 6 partitions so we can demonstrate rebalancing with multiple consumers
    }

    @Bean
    public NewTopic dltTopic(@Value("${app.kafka.topics.dlt}") String topicName) {
        return TopicBuilder.name(topicName).partitions(1).replicas(1).build();
    }

    // =========================================================================
    // Shared base configuration
    // =========================================================================

    /**
     * Base consumer properties shared by all factories.
     * Individual factories override or extend these as needed.
     */
    private Map<String, Object> baseConsumerProperties() {
        Map<String, Object> props = new HashMap<>();

        // -- Connection --
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // -- Deserialization --
        // StringDeserializer is the default for learning; swap to
        // JsonDeserializer or a custom deserializer for production POJOs.
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // -- Offset reset --
        // "earliest" = replay all messages when no committed offset exists.
        // "latest"   = only see new messages (common in production).
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // -- Session management --
        // session.timeout.ms: broker considers consumer dead after this silence
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 45000);
        // heartbeat.interval.ms: frequency of heartbeats to group coordinator
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 15000);
        // max.poll.interval.ms: max gap between poll() calls before eviction
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        // -- Fetch tuning --
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1048576); // 1 MB

        // -- Assignment strategy --
        // CooperativeStickyAssignor enables incremental rebalancing:
        // only the partitions that need to move are revoked, not all of them.
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

        return props;
    }

    // =========================================================================
    // Factory 1: Default (Manual Immediate Ack, Single Record)
    // =========================================================================

    /**
     * Default consumer factory: auto-commit OFF, single-record processing.
     * Used by BasicConsumer and ConsumerGroupDemo.
     */
    @Bean
    public ConsumerFactory<String, String> defaultConsumerFactory() {
        Map<String, Object> props = baseConsumerProperties();
        // Disable auto-commit so Spring manages offsets via ack-mode
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> defaultKafkaListenerContainerFactory(
            ConsumerFactory<String, String> defaultConsumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(defaultConsumerFactory);

        // MANUAL_IMMEDIATE: offset is committed the instant acknowledge() is called.
        // This gives fine-grained control over when offsets are persisted.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        // Concurrency = number of KafkaMessageListenerContainer threads.
        // Each thread gets its own Consumer instance within the same group.
        // Best practice: concurrency <= number of partitions.
        factory.setConcurrency(3);

        return factory;
    }

    // =========================================================================
    // Factory 2: Batch Processing
    // =========================================================================

    /**
     * Batch consumer factory: processes ALL records from a single poll() at once.
     *
     * When to use batch:
     *   - Bulk writes to a database (batch INSERT)
     *   - Aggregation / windowing before forwarding
     *   - High-throughput pipelines where per-record overhead matters
     */
    @Bean
    public ConsumerFactory<String, String> batchConsumerFactory() {
        Map<String, Object> props = baseConsumerProperties();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Increase max.poll.records for batch consumers to get larger batches
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, String> batchConsumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(batchConsumerFactory);

        // Enable batch mode: the @KafkaListener method receives List<ConsumerRecord>
        factory.setBatchListener(true);

        // BATCH ack mode: offsets are committed after the entire batch is processed.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        factory.setConcurrency(3);

        return factory;
    }

    // =========================================================================
    // Factory 3: Manual Commit (for at-least-once / exactly-once patterns)
    // =========================================================================

    /**
     * Manual commit factory: the consumer controls exactly when offsets commit.
     *
     * This is the most control you can have:
     *   1. Process the record
     *   2. Write to external system (DB, cache, etc.)
     *   3. THEN call acknowledgment.acknowledge()
     *
     * If the consumer crashes between step 1 and step 3, the record will be
     * redelivered on restart -- achieving at-least-once semantics.
     */
    @Bean
    public ConsumerFactory<String, String> manualConsumerFactory() {
        Map<String, Object> props = baseConsumerProperties();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Lower max.poll.records for manual commit to limit reprocessing on failure
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> manualKafkaListenerContainerFactory(
            ConsumerFactory<String, String> manualConsumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(manualConsumerFactory);

        // MANUAL: offsets are queued when acknowledge() is called, but only
        // committed when the next poll() happens (or on container shutdown).
        // Use MANUAL_IMMEDIATE if you need the commit to happen instantly.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setConcurrency(1);  // Single thread for ordered processing

        return factory;
    }
}
