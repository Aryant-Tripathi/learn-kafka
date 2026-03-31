package com.kafka.schema.consumer;

import com.kafka.schema.model.UserEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

/**
 * Consumer that reads UserEvent messages from Kafka.
 *
 * In this simplified module, we use Spring's JsonDeserializer.
 * In a full Avro setup, the consumer would use KafkaAvroDeserializer, which:
 * 1. Reads the magic byte (0x0) from the message
 * 2. Reads the schema ID (next 4 bytes)
 * 3. Fetches the writer schema from Schema Registry using the ID (cached after first fetch)
 * 4. Uses the writer schema and the reader schema to deserialize the Avro bytes
 * 5. Returns either a SpecificRecord (generated class) or GenericRecord
 *
 * Schema evolution happens transparently during deserialization:
 * - If the writer used v1 and the reader expects v2, Avro fills in defaults for new fields
 * - If the writer used v2 and the reader expects v1, Avro ignores extra fields
 *
 * Error handling:
 * - Deserialization errors (corrupted data, unknown schema ID) should be routed to a DLQ
 * - Processing errors (business logic failures) can be retried or also sent to DLQ
 */
@Service
public class AvroConsumer {

    private static final Logger log = LoggerFactory.getLogger(AvroConsumer.class);

    /**
     * Listens for UserEvent messages on the "user-events" topic.
     *
     * The @KafkaListener annotation:
     * - topics: which topic(s) to consume from
     * - groupId: consumer group ID (overrides the default from config)
     * - containerFactory: which listener container factory to use
     *
     * Spring automatically deserializes the message using the configured deserializer
     * and maps it to the UserEvent class.
     *
     * @param event the deserialized UserEvent
     * @param key the message key (userId)
     * @param partition the partition this message was consumed from
     * @param offset the offset of this message within the partition
     */
    @KafkaListener(
            topics = "user-events",
            groupId = "schema-registry-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            @Payload UserEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info("Consumed event: key={}, partition={}, offset={}", key, partition, offset);
        log.info("Event details: {}", event);

        // Process the event based on its type
        switch (event.getEventType()) {
            case "CLICK":
                handleClickEvent(event);
                break;
            case "VIEW":
                handleViewEvent(event);
                break;
            case "PURCHASE":
                handlePurchaseEvent(event);
                break;
            case "LOGOUT":
                handleLogoutEvent(event);
                break;
            default:
                log.warn("Unknown event type: {}", event.getEventType());
        }
    }

    private void handleClickEvent(UserEvent event) {
        log.info("Processing CLICK event for user: {}, metadata: {}",
                event.getUserId(), event.getMetadata());
        // Business logic for click events (e.g., update click analytics)
    }

    private void handleViewEvent(UserEvent event) {
        log.info("Processing VIEW event for user: {}", event.getUserId());
        // Business logic for view events (e.g., update page view counters)
    }

    private void handlePurchaseEvent(UserEvent event) {
        log.info("Processing PURCHASE event for user: {}, amount: {}",
                event.getUserId(), event.getAmount());
        // Business logic for purchase events (e.g., update revenue metrics)
    }

    private void handleLogoutEvent(UserEvent event) {
        log.info("Processing LOGOUT event for user: {}", event.getUserId());
        // Business logic for logout events (e.g., update session tracking)
    }
}
