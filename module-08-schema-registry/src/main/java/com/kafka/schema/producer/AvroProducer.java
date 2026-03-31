package com.kafka.schema.producer;

import com.kafka.schema.model.UserEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Producer that sends UserEvent messages to Kafka.
 *
 * In this simplified module, we use Spring's JsonSerializer.
 * In a full Avro setup, the KafkaTemplate would use KafkaAvroSerializer, which:
 * 1. Checks if the schema is already registered in Schema Registry
 * 2. If not, registers it (if auto.register.schemas=true)
 * 3. Gets the schema ID
 * 4. Serializes the record to Avro binary format
 * 5. Prepends the magic byte (0x0) and schema ID (4 bytes) to the payload
 *
 * The producer uses the userId as the message key to ensure all events
 * for the same user go to the same partition (maintaining ordering per user).
 */
@Service
public class AvroProducer {

    private static final Logger log = LoggerFactory.getLogger(AvroProducer.class);

    private static final String TOPIC = "user-events";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public AvroProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Send a UserEvent to the user-events topic.
     *
     * The message key is set to userId to ensure:
     * - All events for the same user go to the same partition
     * - Ordering is preserved per user
     * - KTable/compaction can maintain latest state per user
     *
     * @param event the user event to send
     * @return CompletableFuture with the send result (partition, offset, timestamp)
     */
    public CompletableFuture<SendResult<String, Object>> sendEvent(UserEvent event) {
        log.info("Producing event: userId={}, type={}", event.getUserId(), event.getEventType());

        // Send with userId as the key for partition affinity
        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(TOPIC, event.getUserId(), event);

        // Add callback for logging
        future.whenComplete((result, exception) -> {
            if (exception != null) {
                // Production failure -- could be serialization error, broker unreachable, etc.
                // In a full Avro setup, this could also indicate a schema compatibility failure
                log.error("Failed to produce event for userId={}: {}",
                        event.getUserId(), exception.getMessage(), exception);
            } else {
                // Success -- log the partition and offset for debugging
                log.info("Event produced successfully: userId={}, partition={}, offset={}",
                        event.getUserId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    /**
     * Send a UserEvent to a specific partition.
     * Useful when you need explicit control over partitioning.
     *
     * @param event the user event to send
     * @param partition the target partition number
     * @return CompletableFuture with the send result
     */
    public CompletableFuture<SendResult<String, Object>> sendEventToPartition(
            UserEvent event, int partition) {
        log.info("Producing event to partition {}: userId={}", partition, event.getUserId());
        return kafkaTemplate.send(TOPIC, partition, event.getUserId(), event);
    }
}
