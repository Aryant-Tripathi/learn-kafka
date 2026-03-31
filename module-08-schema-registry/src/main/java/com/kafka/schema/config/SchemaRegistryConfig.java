package com.kafka.schema.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka configuration for Schema Registry integration.
 *
 * This configuration sets up:
 * - ProducerFactory with JSON serialization (simplified approach without Avro code generation)
 * - ConsumerFactory with JSON deserialization
 * - KafkaTemplate for sending messages
 * - KafkaListenerContainerFactory for consuming messages
 *
 * In a production setup with full Avro support, you would:
 * 1. Use KafkaAvroSerializer / KafkaAvroDeserializer from io.confluent.kafka.serializers
 * 2. Configure schema.registry.url to point to your Schema Registry
 * 3. Set specific.avro.reader=true for type-safe deserialization
 * 4. Use avro-maven-plugin to generate Java classes from .avsc files
 *
 * This module uses Spring's JsonSerializer/JsonDeserializer as a simplified
 * demonstration. The EXPLANATION.md covers the full Avro approach.
 */
@Configuration
public class SchemaRegistryConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    /**
     * Producer configuration.
     *
     * For full Avro support with Schema Registry, replace:
     * - StringSerializer -> io.confluent.kafka.serializers.KafkaAvroSerializer
     * - Add: "schema.registry.url" -> "http://localhost:8081"
     * - Add: "auto.register.schemas" -> true (auto-register on first send)
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();

        // Kafka broker address
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Key serializer: always String for this example
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Value serializer: using Spring's JsonSerializer for simplicity
        // For Avro: use io.confluent.kafka.serializers.KafkaAvroSerializer
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                org.springframework.kafka.support.serializer.JsonSerializer.class);

        // Schema Registry URL (used by KafkaAvroSerializer when configured)
        // config.put("schema.registry.url", "http://localhost:8081");

        // Auto-register schemas (default: true)
        // Set to false in production to prevent accidental schema changes
        // config.put("auto.register.schemas", true);

        return new DefaultKafkaProducerFactory<>(config);
    }

    /**
     * Consumer configuration.
     *
     * For full Avro support with Schema Registry, replace:
     * - StringDeserializer -> io.confluent.kafka.serializers.KafkaAvroDeserializer
     * - Add: "schema.registry.url" -> "http://localhost:8081"
     * - Add: "specific.avro.reader" -> true (for generated Avro classes)
     *        or false (for GenericRecord)
     */
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();

        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // Key deserializer
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Value deserializer: using Spring's JsonDeserializer for simplicity
        // For Avro: use io.confluent.kafka.serializers.KafkaAvroDeserializer
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                org.springframework.kafka.support.serializer.JsonDeserializer.class);

        // Trust all packages for deserialization (development only)
        // In production, specify exact packages: "com.kafka.schema.model"
        config.put("spring.json.trusted.packages", "*");

        // Schema Registry URL (used by KafkaAvroDeserializer when configured)
        // config.put("schema.registry.url", "http://localhost:8081");

        // Use specific Avro reader (true = generated class, false = GenericRecord)
        // config.put("specific.avro.reader", true);

        // Start from earliest offset for demo purposes
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        return new DefaultKafkaConsumerFactory<>(config);
    }

    /**
     * KafkaTemplate for producing messages.
     */
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    /**
     * Kafka listener container factory for consuming messages.
     * Configures concurrency and other consumer container properties.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        // Number of concurrent consumer threads
        factory.setConcurrency(1);
        return factory;
    }
}
