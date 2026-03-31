package com.kafka.patterns.eventsourcing;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * Kafka-based Event Store for the Event Sourcing pattern.
 *
 * RESPONSIBILITIES:
 * 1. Append events to Kafka (the write path)
 * 2. Load all events for a given aggregate (the read path)
 *
 * HOW IT WORKS:
 *
 * Write path:
 *   - Serialize the event to JSON
 *   - Publish to the "order-events" topic with aggregateId as the key
 *   - The key ensures all events for the same aggregate go to the same partition
 *   - Within a partition, events are ordered by offset (which matches append order)
 *
 * Read path:
 *   - Create a temporary consumer with a unique group ID
 *   - Subscribe to the "order-events" topic
 *   - Read ALL messages from the beginning
 *   - Filter for events matching the requested aggregateId
 *   - Return the filtered events in order
 *
 * LIMITATIONS (vs a production event store):
 *
 * 1. No conditional writes: Kafka does not support "write only if current
 *    version is N". This means two concurrent writers can both succeed,
 *    potentially creating conflicting events. In production, use a database
 *    (with optimistic locking) as the primary store and Kafka for propagation.
 *
 * 2. Reading requires scanning: To load events for one aggregate, we must
 *    read the entire partition and filter. In production, use a database
 *    index or a dedicated event store (EventStoreDB, Axon) for efficient reads.
 *
 * 3. No snapshots: For aggregates with many events, replaying from the
 *    beginning is slow. Production systems use periodic snapshots.
 */
@Component
public class EventStore {

    private static final Logger log = LoggerFactory.getLogger(EventStore.class);
    private static final String TOPIC = "order-events";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String bootstrapServers;

    public EventStore(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.bootstrapServers = bootstrapServers;
    }

    /**
     * Appends an event to the event store (Kafka topic).
     *
     * The event is serialized to JSON and published to the "order-events" topic.
     * The aggregateId is used as the message key, ensuring all events for the
     * same order go to the same partition (and are thus ordered).
     *
     * This method blocks until the broker acknowledges the write (synchronous send).
     * In production, you might use async sends with callbacks for higher throughput.
     *
     * @param event The event to append
     * @throws RuntimeException if serialization or Kafka publish fails
     */
    public void appendEvent(OrderEvent event) {
        try {
            // Serialize the event to JSON
            String eventJson = objectMapper.writeValueAsString(event);

            log.info("Appending event to store: type={}, aggregateId={}, version={}",
                    event.getEventType(), event.getAggregateId(), event.getVersion());

            // Publish to Kafka synchronously (wait for ack)
            // Key = aggregateId ensures partition co-location
            kafkaTemplate.send(TOPIC, event.getAggregateId(), eventJson)
                    .get(); // .get() makes it synchronous

            log.info("Event appended successfully: eventId={}", event.getEventId());
        } catch (ExecutionException | InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to append event to store", e);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize event", e);
        }
    }

    /**
     * Loads all events for a given aggregate ID by reading from the Kafka topic.
     *
     * IMPORTANT: This is a simplified implementation for learning purposes.
     * It creates a temporary consumer, reads ALL messages from the beginning
     * of the topic, and filters for the requested aggregateId.
     *
     * In production, you would:
     * 1. Use a database (indexed by aggregateId) for efficient lookups
     * 2. Use Kafka for event propagation, not as a primary query store
     * 3. Implement snapshots to avoid reading the entire history
     *
     * @param aggregateId The ID of the aggregate to load events for
     * @return List of events in order, or empty list if no events found
     */
    public List<OrderEvent> loadEvents(String aggregateId) {
        log.info("Loading events for aggregate: {}", aggregateId);

        List<OrderEvent> events = new ArrayList<>();

        // Create a temporary consumer with a unique group ID
        // Each call gets its own group so it reads from the beginning
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "event-store-reader-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Read from beginning
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // Don't commit offsets

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));

            // Poll until we get all events (with a timeout to avoid infinite waiting)
            // We poll multiple times because the first poll may trigger partition assignment
            int emptyPolls = 0;
            int maxEmptyPolls = 3; // Stop after 3 consecutive empty polls

            while (emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }

                emptyPolls = 0; // Reset counter on non-empty poll

                for (ConsumerRecord<String, String> record : records) {
                    // Filter for events matching our aggregateId
                    if (aggregateId.equals(record.key())) {
                        try {
                            OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);
                            events.add(event);
                        } catch (Exception e) {
                            log.warn("Failed to deserialize event at offset {}: {}",
                                    record.offset(), e.getMessage());
                        }
                    }
                }
            }
        }

        log.info("Loaded {} events for aggregate: {}", events.size(), aggregateId);
        return events;
    }
}
