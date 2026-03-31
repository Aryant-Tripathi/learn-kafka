package com.kafka.advancedconsumers.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Demonstrates non-blocking retry with @RetryableTopic.
 *
 * HOW @RetryableTopic WORKS:
 *
 * 1. TOPIC CREATION
 *    Spring Kafka automatically creates retry topics and a DLT at startup:
 *    - retryable-orders-retry-0  (first retry, 1s delay)
 *    - retryable-orders-retry-1  (second retry, 2s delay)
 *    - retryable-orders-retry-2  (third retry, 4s delay)
 *    - retryable-orders-dlt      (dead letter topic)
 *
 * 2. FAILURE HANDLING
 *    When the listener throws an exception:
 *    - The message is sent to the next retry topic (e.g., retryable-orders-retry-0)
 *    - The original consumer commits the offset and continues processing new messages
 *    - A separate consumer reads the retry topic after the configured delay
 *
 * 3. RETRY TOPICS
 *    Each retry topic has its own consumer that:
 *    - Waits until the configured delay has elapsed (using partition pause/resume)
 *    - Attempts to process the message again
 *    - On failure, sends to the next retry topic
 *
 * 4. DLT
 *    After all retry attempts are exhausted, the message goes to the DLT.
 *    The @DltHandler method processes DLT messages.
 *
 * NON-BLOCKING ADVANTAGE:
 * Unlike blocking retry, the main consumer is NEVER blocked waiting for a retry.
 * It immediately moves on to the next message. This maintains high throughput
 * even when some messages fail.
 *
 * ORDERING NOTE:
 * Non-blocking retry does NOT preserve ordering. A retried message will be
 * processed after newer messages. Use blocking retry if ordering is critical.
 */
@Component
public class RetryableConsumer {

    private static final Logger log = LoggerFactory.getLogger(RetryableConsumer.class);

    /**
     * Main listener with non-blocking retry configuration.
     *
     * @RetryableTopic parameters:
     * - attempts = "4": Total attempts = 1 original + 3 retries
     * - backoff: Exponential backoff starting at 1s, doubling each time
     *   Retry 1: 1000ms, Retry 2: 2000ms, Retry 3: 4000ms
     * - dltStrategy = FAIL_ON_ERROR: If DLT publishing fails, throw exception
     *   (alternative: ALWAYS_RETRY_ON_ERROR keeps retrying DLT publication)
     * - autoCreateTopics = "true": Create retry/DLT topics if they don't exist
     * - include = {}: Which exceptions should trigger retry (empty = all)
     * - exclude = {}: Which exceptions should skip retry and go to DLT
     *
     * PROCESSING LOGIC:
     * This example simulates a flaky external service call. Messages with
     * "FAIL" in the value will throw an exception, triggering the retry flow.
     * This lets you observe messages moving through retry topics to the DLT.
     */
    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000),
            autoCreateTopics = "true",
            include = {RuntimeException.class}
    )
    @KafkaListener(
            topics = "${kafka.topics.retryable-orders:retryable-orders}",
            groupId = "retryable-consumer-group"
    )
    public void consume(
            ConsumerRecord<String, String> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Received message: topic={}, partition={}, offset={}, key={}, value={}",
                topic, partition, offset, record.key(), record.value());

        // Simulate processing that may fail
        // Messages containing "FAIL" will trigger the retry flow
        if (record.value() != null && record.value().contains("FAIL")) {
            log.warn("Processing failed for message: key={}, value={}", record.key(), record.value());
            throw new RuntimeException(
                    "Simulated processing failure for: " + record.value());
        }

        // Simulate processing that may encounter transient errors
        // Messages containing "FLAKY" will fail randomly (~50% of the time)
        if (record.value() != null && record.value().contains("FLAKY")) {
            if (Math.random() < 0.5) {
                log.warn("Flaky processing failed: key={}", record.key());
                throw new RuntimeException("Transient failure for: " + record.value());
            }
        }

        // Successful processing
        log.info("Successfully processed message: key={}, value={}", record.key(), record.value());
    }

    /**
     * Dead Letter Topic handler.
     *
     * This method is called when a message has exhausted all retry attempts.
     * It receives the same message that failed processing, along with
     * error metadata in the headers.
     *
     * TYPICAL DLT HANDLER RESPONSIBILITIES:
     * 1. Log the failure with full context for debugging
     * 2. Send an alert (email, Slack, PagerDuty) for critical failures
     * 3. Store in a database for audit/reprocessing
     * 4. Publish to a monitoring system
     *
     * HEADERS AVAILABLE:
     * - kafka_dlt-exception-fqcn: Exception class name
     * - kafka_dlt-exception-message: Error message
     * - kafka_dlt-exception-stacktrace: Stack trace
     * - kafka_dlt-original-topic: Where the message originally came from
     * - kafka_dlt-original-partition: Original partition
     * - kafka_dlt-original-offset: Original offset
     * - kafka_dlt-original-timestamp: Original timestamp
     */
    @DltHandler
    public void handleDlt(
            ConsumerRecord<String, String> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        log.error("DLT Handler - Message exhausted all retries: " +
                        "topic={}, key={}, value={}, partition={}, offset={}",
                topic,
                record.key(),
                record.value(),
                record.partition(),
                record.offset());

        // Log all headers for debugging
        record.headers().forEach(header -> {
            log.error("DLT Header: {}={}", header.key(),
                    new String(header.value()));
        });

        // In production:
        // - alertService.sendAlert("DLT message received", record);
        // - dltRepository.save(record);
        // - metricsRegistry.counter("kafka.dlt.messages").increment();
    }
}
