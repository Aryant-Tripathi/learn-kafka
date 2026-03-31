package com.kafka.streams.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultProperties;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration for Kafka Streams.
 *
 * Key concepts:
 * - {@link EnableKafkaStreams} activates Kafka Streams support in Spring Boot
 * - {@link KafkaStreamsConfiguration} wraps the Kafka Streams properties
 * - Spring creates a {@link org.springframework.kafka.config.StreamsBuilderFactoryBean}
 *   that manages the KafkaStreams lifecycle (start/stop with application context)
 *
 * The StreamsBuilderFactoryBean provides a {@link org.apache.kafka.streams.StreamsBuilder}
 * that topology beans use to define their processing logic.
 */
@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.streams.application-id}")
    private String applicationId;

    /**
     * Defines the default Kafka Streams configuration properties.
     *
     * Important properties:
     * - APPLICATION_ID_CONFIG: Unique identifier for this Streams application (used as consumer group ID)
     * - BOOTSTRAP_SERVERS_CONFIG: Kafka broker addresses
     * - DEFAULT_KEY_SERDE_CLASS_CONFIG: Default serializer/deserializer for keys
     * - DEFAULT_VALUE_SERDE_CLASS_CONFIG: Default serializer/deserializer for values
     * - DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER: How to handle records that fail deserialization
     */
    @Bean(name = KafkaStreamsDefaultProperties.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration kStreamsConfig() {
        Map<String, Object> props = new HashMap<>();

        // Required: application ID acts as the consumer group ID for this Streams app
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);

        // Required: Kafka broker addresses
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Default Serdes for key and value serialization/deserialization
        // These can be overridden per-operation using Consumed, Produced, or Materialized
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        // Handle deserialization errors by logging and skipping the bad record
        // Alternative: LogAndFailExceptionHandler (default) stops the application
        props.put(
                StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class
        );

        // Number of stream threads per instance (increase for higher parallelism)
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        // State store directory on local disk (RocksDB files stored here)
        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams");

        // Application server config for interactive queries
        // This tells other instances where to find this instance's REST API
        props.put(StreamsConfig.APPLICATION_SERVER_CONFIG, "localhost:8080");

        return new KafkaStreamsConfiguration(props);
    }
}
