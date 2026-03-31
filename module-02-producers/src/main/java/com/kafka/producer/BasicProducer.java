package com.kafka.producer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Basic String Producer demonstrating synchronous and asynchronous send patterns.
 *
 * This service covers the fundamental producer operations:
 * 1. Asynchronous send with CompletableFuture callbacks
 * 2. Synchronous (blocking) send with get()
 * 3. Send with explicit key for partition routing
 * 4. Send with headers
 * 5. Error handling with dead letter collection
 *
 * Key concepts demonstrated:
 * - KafkaTemplate.send() returns a CompletableFuture (non-blocking)
 * - .get() on the future blocks until the broker acknowledges
 * - Callbacks (whenComplete) handle success/failure asynchronously
 * - Failed messages are collected in a dead letter list for later inspection
 */
@Service
public class BasicProducer {

    private static final Logger log = LoggerFactory.getLogger(BasicProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${app.kafka.topics.basic}")
    private String topicName;

    /**
     * Thread-safe list to store messages that failed to send.
     * In production, you would use a proper dead letter queue (DLQ topic).
     */
    private final List<String> deadLetters = Collections.synchronizedList(new ArrayList<>());

    /**
     * Constructor injection with @Qualifier to select the string template.
     * Spring has multiple KafkaTemplate beans; we need the string one.
     */
    public BasicProducer(@Qualifier("stringKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // =========================================================================
    // Asynchronous Send (Non-blocking)
    // =========================================================================

    /**
     * Send a message asynchronously with a callback.
     *
     * This is the recommended approach for most use cases:
     * - send() returns immediately (non-blocking)
     * - The callback fires when the broker acknowledges (or fails)
     * - The application thread is free to do other work
     *
     * @param key   the message key (determines partition assignment)
     * @param value the message payload
     */
    public void sendAsync(String key, String value) {
        log.info("Sending async: key={}, value={}", key, value);

        // send() is non-blocking - returns a CompletableFuture immediately
        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topicName, key, value);

        // whenComplete is called when the future resolves (success or failure)
        // This callback runs in the producer's I/O thread - keep it lightweight
        future.whenComplete((result, exception) -> {
            if (exception != null) {
                // Send failed after all retries
                log.error("Async send FAILED for key={}: {}", key, exception.getMessage());
                deadLetters.add("FAILED [key=" + key + ", value=" + value + "]: " + exception.getMessage());
            } else {
                // Send succeeded
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("Async send SUCCESS: topic={}, partition={}, offset={}, timestamp={}",
                        metadata.topic(), metadata.partition(),
                        metadata.offset(), metadata.timestamp());
            }
        });
    }

    // =========================================================================
    // Synchronous Send (Blocking)
    // =========================================================================

    /**
     * Send a message synchronously (blocks until broker acknowledges).
     *
     * Use synchronous sends when:
     * - You need to guarantee the message was persisted before proceeding
     * - You are implementing request-reply patterns
     * - You need the RecordMetadata immediately (offset, partition, etc.)
     *
     * Trade-off: Much lower throughput than async (blocked thread waiting for ack).
     *
     * @param key   the message key
     * @param value the message payload
     * @return the record metadata from the broker, or null if send failed
     */
    public RecordMetadata sendSync(String key, String value) {
        log.info("Sending sync: key={}, value={}", key, value);

        try {
            // .get() blocks the calling thread until the broker acknowledges
            // The timeout prevents indefinite blocking
            SendResult<String, String> result =
                    kafkaTemplate.send(topicName, key, value).get(10, TimeUnit.SECONDS);

            RecordMetadata metadata = result.getRecordMetadata();
            log.info("Sync send SUCCESS: topic={}, partition={}, offset={}",
                    metadata.topic(), metadata.partition(), metadata.offset());
            return metadata;

        } catch (Exception e) {
            // This catches:
            // - ExecutionException: wraps the actual Kafka error
            // - TimeoutException: the get() timed out
            // - InterruptedException: thread was interrupted
            log.error("Sync send FAILED for key={}: {}", key, e.getMessage(), e);
            deadLetters.add("FAILED [key=" + key + ", value=" + value + "]: " + e.getMessage());
            return null;
        }
    }

    // =========================================================================
    // Send with Headers
    // =========================================================================

    /**
     * Send a message with custom headers.
     *
     * Headers are key-value pairs (String -> byte[]) that travel with the message.
     * Common uses:
     * - Correlation IDs for tracing
     * - Source system identification
     * - Content type hints
     * - Routing metadata
     *
     * @param key         the message key
     * @param value       the message payload
     * @param headerKey   custom header name
     * @param headerValue custom header value
     */
    public void sendWithHeaders(String key, String value, String headerKey, String headerValue) {
        log.info("Sending with header: key={}, header={}={}", key, headerKey, headerValue);

        // Create a ProducerRecord manually to add headers
        ProducerRecord<String, String> record = new ProducerRecord<>(topicName, key, value);
        record.headers().add(headerKey, headerValue.getBytes());

        kafkaTemplate.send(record).whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Send with headers FAILED: {}", exception.getMessage());
            } else {
                log.info("Send with headers SUCCESS: offset={}",
                        result.getRecordMetadata().offset());
            }
        });
    }

    // =========================================================================
    // Dead Letter Access
    // =========================================================================

    /**
     * Returns the list of failed messages (dead letters).
     * In a real system, these would be in a dead letter topic.
     */
    public List<String> getDeadLetters() {
        return new ArrayList<>(deadLetters);
    }

    /**
     * Clears the dead letter list.
     */
    public void clearDeadLetters() {
        deadLetters.clear();
    }
}
