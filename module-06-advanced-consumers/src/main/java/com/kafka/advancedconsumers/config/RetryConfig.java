package com.kafka.advancedconsumers.config;

import com.kafka.advancedconsumers.handler.CustomErrorHandler;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration for retry, error handling, and Dead Letter Topics.
 *
 * This class sets up the error handling pipeline:
 *
 * 1. CUSTOM ERROR HANDLER (CommonErrorHandler)
 *    - Classifies exceptions as retriable vs non-retriable
 *    - Controls retry backoff behavior
 *    - Delegates to DeadLetterPublishingRecoverer after retries are exhausted
 *
 * 2. DEAD LETTER PUBLISHING RECOVERER
 *    - Sends failed messages to <original-topic>.DLT
 *    - Adds error metadata headers (exception class, message, stacktrace)
 *    - Adds original topic/partition/offset headers for tracing
 *
 * 3. KAFKA TEMPLATE FOR DLT
 *    - Dedicated producer for publishing to DLT topics
 *    - Separate from the application's main producer
 *
 * NOTE: The @RetryableTopic annotation (on RetryableConsumer) creates its own
 * retry infrastructure with retry topics. This config handles errors for
 * consumers that do NOT use @RetryableTopic (like SeekConsumer).
 */
@Configuration
public class RetryConfig {

    private static final Logger log = LoggerFactory.getLogger(RetryConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * Producer factory for DLT publishing.
     *
     * This is a separate factory from the application's main producer.
     * It does not need transactional capabilities since DLT messages
     * are best-effort (if DLT publishing fails, we log and skip).
     */
    @Bean
    public ProducerFactory<String, String> dltProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    /**
     * KafkaTemplate used by DeadLetterPublishingRecoverer to send to DLT topics.
     */
    @Bean
    public KafkaTemplate<String, String> dltKafkaTemplate(
            ProducerFactory<String, String> dltProducerFactory) {
        return new KafkaTemplate<>(dltProducerFactory);
    }

    /**
     * Dead Letter Publishing Recoverer.
     *
     * When a consumer exhausts all retry attempts, this recoverer:
     * 1. Creates the DLT topic name: <original-topic>.DLT
     * 2. Builds a ProducerRecord with the original key/value
     * 3. Adds error metadata headers:
     *    - kafka_dlt-exception-fqcn: Full exception class name
     *    - kafka_dlt-exception-message: Exception message
     *    - kafka_dlt-exception-stacktrace: Full stack trace
     *    - kafka_dlt-original-topic: Source topic
     *    - kafka_dlt-original-partition: Source partition
     *    - kafka_dlt-original-offset: Source offset
     * 4. Sends the record to the DLT
     *
     * The DLT message preserves the original key for partition affinity
     * (if the DLT has the same number of partitions, messages end up
     * in the corresponding partition).
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, String> dltKafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(dltKafkaTemplate);

        // Log every DLT publish for monitoring
        recoverer.setHeadersFunction((consumerRecord, exception) -> {
            log.warn("Publishing to DLT: topic={}, partition={}, offset={}, exception={}",
                    consumerRecord.topic(),
                    consumerRecord.partition(),
                    consumerRecord.offset(),
                    exception.getClass().getSimpleName());
            return null; // Use default headers
        });

        return recoverer;
    }

    /**
     * Custom error handler for listener containers.
     *
     * This is the entry point for all consumer errors (except @RetryableTopic
     * consumers which manage their own error handling).
     *
     * See CustomErrorHandler for exception classification and retry logic.
     */
    @Bean
    public CommonErrorHandler customErrorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer) {
        return new CustomErrorHandler(deadLetterPublishingRecoverer);
    }
}
