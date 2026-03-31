package com.kafka.advancedproducers.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration for the transactional Kafka producer.
 *
 * WHY A SEPARATE CONFIGURATION?
 * Spring Boot's auto-configured KafkaTemplate is non-transactional by default.
 * To use executeInTransaction() or @Transactional with Kafka, we need a
 * ProducerFactory that has a transactional.id prefix set.
 *
 * This configuration creates:
 * 1. A ProducerFactory with transactional.id prefix -- enables Kafka transactions
 * 2. A KafkaTemplate that uses the transactional factory
 * 3. A KafkaTransactionManager -- integrates with Spring's @Transactional
 *
 * IMPORTANT NOTES:
 * - The transactional.id prefix must be unique per application instance.
 *   Kafka appends a sequence number to create unique IDs for each producer.
 * - Transactional producers are automatically idempotent (enable.idempotence=true
 *   is forced by the Kafka client when transactional.id is set).
 * - The KafkaTransactionManager should be referenced by name in @Transactional
 *   annotations: @Transactional("kafkaTransactionManager")
 */
@Configuration
public class TransactionalProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.transactional.id-prefix:txn-producer-}")
    private String transactionalIdPrefix;

    /**
     * Creates a ProducerFactory configured for transactional use.
     *
     * Key settings:
     * - TRANSACTIONAL_ID_CONFIG: Enables transactions. Each producer instance
     *   gets a unique ID like "txn-producer-0", "txn-producer-1", etc.
     * - ENABLE_IDEMPOTENCE_CONFIG: Forced to true by transactional mode.
     * - ACKS_CONFIG: Forced to "all" by idempotent mode.
     */
    @Bean
    public ProducerFactory<String, String> transactionalProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();

        // Connection
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Serialization
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Idempotency (forced by transactional mode, but explicit for clarity)
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // Performance tuning for transactional producer
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);        // 32 KB
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);            // 10ms wait
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");  // Fast compression

        // Retry configuration
        configProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        configProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);

        // Create factory and set transactional ID prefix
        DefaultKafkaProducerFactory<String, String> factory =
                new DefaultKafkaProducerFactory<>(configProps);

        // This is the key line: setting a transactional.id prefix enables transactions.
        // Kafka will create IDs like "txn-producer-0", "txn-producer-1", etc.
        factory.setTransactionIdPrefix(transactionalIdPrefix);

        return factory;
    }

    /**
     * Creates a KafkaTemplate that uses the transactional ProducerFactory.
     *
     * This template MUST be used for transactional operations:
     * - executeInTransaction() for programmatic transactions
     * - Injected into @Transactional methods that need Kafka transactions
     *
     * Non-transactional sends will also work but will be wrapped in a
     * transaction automatically.
     */
    @Bean
    public KafkaTemplate<String, String> transactionalKafkaTemplate(
            ProducerFactory<String, String> transactionalProducerFactory) {
        return new KafkaTemplate<>(transactionalProducerFactory);
    }

    /**
     * Creates a KafkaTransactionManager for Spring's @Transactional support.
     *
     * With this bean, you can annotate methods with:
     *   @Transactional("kafkaTransactionManager")
     *
     * Spring will:
     * 1. Begin a Kafka transaction before the method executes
     * 2. Commit the transaction when the method returns normally
     * 3. Abort the transaction if the method throws an exception
     *
     * NOTE: This only manages Kafka transactions. For coordinating with
     * database transactions, you would need ChainedTransactionManager or
     * a different approach (covered in later modules).
     */
    @Bean
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> transactionalProducerFactory) {
        return new KafkaTransactionManager<>(transactionalProducerFactory);
    }
}
