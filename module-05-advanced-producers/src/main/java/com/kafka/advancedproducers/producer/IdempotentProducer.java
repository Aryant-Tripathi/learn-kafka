package com.kafka.advancedproducers.producer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Demonstrates the Idempotent Producer pattern.
 *
 * HOW IDEMPOTENCY WORKS:
 * When enable.idempotence=true (configured in application.yml), the Kafka client:
 * 1. Obtains a unique Producer ID (PID) from the broker on startup
 * 2. Assigns a monotonically increasing sequence number to each message per partition
 * 3. The broker tracks the last 5 sequence numbers per <PID, Partition>
 * 4. If a duplicate sequence number arrives, the broker silently discards it
 *
 * WHAT THIS MEANS FOR YOUR CODE:
 * - No code changes needed! Idempotency is a protocol-level feature.
 * - Retries are safe: if an ACK is lost, the retry won't create duplicates.
 * - Ordering is preserved even with max.in.flight.requests <= 5.
 *
 * LIMITATIONS:
 * - PID is ephemeral: restarts get a new PID, so cross-session dedup requires
 *   transactional producers.
 * - Only prevents duplicates caused by producer retries, NOT application-level
 *   duplicate sends (e.g., calling send() twice with the same data).
 *
 * This class uses the default (non-transactional) KafkaTemplate auto-configured
 * by Spring Boot from the application.yml settings.
 */
@Component
public class IdempotentProducer {

    private static final Logger log = LoggerFactory.getLogger(IdempotentProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.transactional.topics.idempotent-demo:idempotent-demo-topic}")
    private String topic;

    public IdempotentProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Sends a message using the idempotent producer.
     *
     * The send() method is asynchronous -- it returns a CompletableFuture.
     * We attach callbacks to log the result:
     * - On success: log the partition, offset, and timestamp
     * - On failure: log the error (retriable errors are handled internally by the client)
     *
     * BEHIND THE SCENES:
     * 1. KafkaTemplate.send() serializes the key/value and adds them to the batch
     *    for the target partition.
     * 2. The batch is sent when batch.size is reached OR linger.ms expires.
     * 3. Each batch carries the PID and a sequence number.
     * 4. The broker writes the batch to the log and returns the base offset.
     * 5. If the ACK is lost, the client retries with the same sequence number.
     * 6. The broker detects the duplicate and returns success without re-writing.
     *
     * @param key   Message key (determines partition assignment)
     * @param value Message value (the payload)
     * @return CompletableFuture that completes when the broker acknowledges
     */
    public CompletableFuture<SendResult<String, String>> send(String key, String value) {
        log.info("Sending idempotent message: key={}, value={}", key, value);

        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topic, key, value);

        // Attach async callbacks for observability
        future.whenComplete((result, exception) -> {
            if (exception == null) {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info(
                        "Message sent successfully: topic={}, partition={}, offset={}, timestamp={}",
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset(),
                        metadata.timestamp()
                );
            } else {
                // This fires for non-retriable errors or when delivery.timeout.ms is exceeded.
                // Retriable errors (network blips, leader election) are handled internally.
                log.error("Failed to send message: key={}, error={}", key, exception.getMessage());
            }
        });

        return future;
    }

    /**
     * Sends a message to a specific partition.
     *
     * Useful for demonstrating that idempotency works per <PID, Partition> pair.
     * You can send the same message twice to see that the broker deduplicates the retry
     * (but NOT an intentional duplicate send from the application).
     *
     * @param partition Target partition number
     * @param key       Message key
     * @param value     Message value
     * @return CompletableFuture for the send result
     */
    public CompletableFuture<SendResult<String, String>> sendToPartition(
            int partition, String key, String value) {

        log.info("Sending to specific partition: partition={}, key={}, value={}",
                partition, key, value);

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, partition, key, value);

        return kafkaTemplate.send(record);
    }

    /**
     * Sends a batch of messages to demonstrate batching behavior.
     *
     * With linger.ms=20 (from application.yml), messages sent in quick succession
     * will be batched together, reducing network round trips.
     *
     * Monitor the metric 'records-per-request-avg' to see batching efficiency.
     *
     * @param key       Message key prefix
     * @param value     Message value prefix
     * @param count     Number of messages to send
     */
    public void sendBatch(String key, String value, int count) {
        log.info("Sending batch of {} messages", count);
        long startTime = System.currentTimeMillis();

        for (int i = 0; i < count; i++) {
            String msgKey = key + "-" + i;
            String msgValue = value + "-" + i;
            kafkaTemplate.send(topic, msgKey, msgValue);
        }

        long elapsed = System.currentTimeMillis() - startTime;
        log.info("Batch of {} messages queued in {}ms (avg {:.2f}ms/msg)",
                count, elapsed, (double) elapsed / count);
    }
}
