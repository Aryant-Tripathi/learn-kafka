package com.kafka.config;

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
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * =============================================================================
 * Error Handling & Dead Letter Topic (DLT) Configuration
 * =============================================================================
 *
 * WHAT HAPPENS WHEN A CONSUMER FAILS TO PROCESS A RECORD?
 *
 * Without error handling:
 *   - The exception propagates up
 *   - The consumer container may stop or retry infinitely
 *   - The entire consumer stalls on one bad record ("poison pill")
 *
 * With a proper error handler:
 *   - Failed records are retried a configurable number of times
 *   - After exhausting retries, the record is sent to a Dead Letter Topic (DLT)
 *   - The consumer continues processing the next record
 *
 * DEAD LETTER TOPIC (DLT):
 *
 *   A DLT is a separate Kafka topic where unprocessable messages are parked.
 *   Convention: <original-topic>.DLT
 *
 *   Benefits:
 *     - Failed records are preserved (not lost)
 *     - Main consumer is not blocked
 *     - You can inspect and reprocess DLT records later
 *     - Monitoring: alert when DLT receives records
 *
 * RETRY STRATEGIES:
 *
 *   FixedBackOff:
 *     - Same delay between each retry
 *     - Simple, predictable
 *
 *   ExponentialBackOff:
 *     - Delay doubles each time (1s, 2s, 4s, 8s, ...)
 *     - Better for transient failures (network, API rate limits)
 *
 * SPRING KAFKA ERROR HANDLERS:
 *
 *   DefaultErrorHandler (Spring Kafka 2.8+):
 *     - Replaces SeekToCurrentErrorHandler
 *     - Retries failed records with backoff
 *     - Supports recovery (DLT, logging, custom)
 *     - Can be configured per-container or globally
 */
@Configuration
public class ErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(ErrorHandlingConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // =========================================================================
    // KafkaTemplate for DLT (needs a producer to write to the DLT topic)
    // =========================================================================

    /**
     * A ProducerFactory specifically for the Dead Letter Topic publisher.
     * This is separate from any producer used in other modules.
     */
    @Bean
    public ProducerFactory<String, String> dltProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> dltKafkaTemplate(
            ProducerFactory<String, String> dltProducerFactory) {
        return new KafkaTemplate<>(dltProducerFactory);
    }

    // =========================================================================
    // Dead Letter Publishing Recoverer
    // =========================================================================

    /**
     * DeadLetterPublishingRecoverer: when retries are exhausted, send the
     * failed record to a DLT topic.
     *
     * Default DLT topic naming: <original-topic>.DLT
     * Example: "module03-basic-topic" -> "module03-basic-topic.DLT"
     *
     * The recoverer preserves:
     *   - Original key and value
     *   - Original headers
     *   - Adds headers: exception class, message, stack trace, original topic/partition/offset
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, String> dltKafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(dltKafkaTemplate);

        // You can customize the DLT topic name:
        // DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
        //     dltKafkaTemplate,
        //     (record, exception) -> new TopicPartition(record.topic() + ".DLT", record.partition())
        // );

        return recoverer;
    }

    // =========================================================================
    // Error Handler with Retry + DLT
    // =========================================================================

    /**
     * DefaultErrorHandler: retries failed records with backoff, then recovers to DLT.
     *
     * Configuration:
     *   - FixedBackOff(interval, maxAttempts):
     *       interval = 1000ms (1 second between retries)
     *       maxAttempts = 3 (retry 3 times, then give up)
     *   - Total attempts = maxAttempts + 1 (first attempt + retries)
     *     but FixedBackOff maxAttempts means total retries, so:
     *     first attempt + 3 retries = 4 total attempts
     *
     * After retries exhausted:
     *   -> DeadLetterPublishingRecoverer sends the record to the DLT
     *   -> Consumer moves on to the next record
     *
     * IMPORTANT: This handler is automatically applied to all listener
     * containers unless they override it. To apply to specific containers,
     * set it on the factory: factory.setCommonErrorHandler(errorHandler);
     */
    @Bean
    public CommonErrorHandler commonErrorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer) {

        // FixedBackOff(intervalMillis, maxAttempts)
        // Retry 3 times with 1-second intervals, then send to DLT
        FixedBackOff fixedBackOff = new FixedBackOff(1000L, 3L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                deadLetterPublishingRecoverer,
                fixedBackOff
        );

        // =====================================================================
        // Optional: Configure which exceptions should NOT be retried
        // =====================================================================
        // Some exceptions are not retryable (bad data, missing fields, etc.)
        // Skip retries and send directly to DLT for these:
        errorHandler.addNotRetryableExceptions(
                com.fasterxml.jackson.core.JsonProcessingException.class,
                org.apache.kafka.common.errors.SerializationException.class
        );

        // =====================================================================
        // Optional: Configure which exceptions SHOULD be retried
        // =====================================================================
        // errorHandler.addRetryableExceptions(
        //     java.net.ConnectException.class,
        //     java.sql.SQLTransientException.class
        // );

        // Log retry attempts
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            log.warn("[ErrorHandler] Retry attempt {} for record at topic={}, " +
                            "partition={}, offset={}. Error: {}",
                    deliveryAttempt,
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    ex.getMessage());
        });

        return errorHandler;
    }
}
