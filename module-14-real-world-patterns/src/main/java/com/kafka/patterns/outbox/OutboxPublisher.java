package com.kafka.patterns.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Outbox Publisher - Polls the outbox table and publishes events to Kafka.
 *
 * This is the "relay" component of the Outbox Pattern. It bridges the gap
 * between the database (where events are stored transactionally) and Kafka
 * (where events need to be published for other services to consume).
 *
 * HOW IT WORKS:
 * 1. Every 100ms (configurable), poll the outbox_events table for unpublished events
 * 2. For each unpublished event:
 *    a. Send the event to the appropriate Kafka topic
 *    b. Wait for Kafka acknowledgment (synchronous send)
 *    c. Mark the event as published in the database
 * 3. If Kafka send fails, leave the event as unpublished (retry on next poll)
 *
 * GUARANTEES:
 * - At-least-once delivery to Kafka
 *   (if we crash after Kafka ack but before DB update, we'll re-publish on restart)
 * - Ordering within an aggregate (events are polled in createdAt order)
 * - No event loss (events persist in DB until successfully published)
 *
 * FAILURE SCENARIOS:
 *
 * Scenario 1: Kafka is down
 *   -> send() throws an exception
 *   -> Event remains published=false
 *   -> Retried on next poll cycle
 *   -> Events accumulate in outbox table (monitor table size!)
 *
 * Scenario 2: Publisher crashes after Kafka ack, before DB update
 *   -> Event is in Kafka AND still published=false in DB
 *   -> On restart, event is re-published (duplicate)
 *   -> Consumers MUST be idempotent (deduplicate by event ID)
 *
 * Scenario 3: Database is down
 *   -> Cannot read outbox table
 *   -> No events published during DB outage
 *   -> Events published after DB recovery
 *
 * PRODUCTION IMPROVEMENTS:
 * - Use Debezium CDC instead of polling (lower latency, no DB load)
 * - Batch publishing (send multiple events in one Kafka transaction)
 * - Delete published events instead of flagging (reduces table size)
 * - Add metrics: events published/sec, publish latency, outbox table size
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final String OUTBOX_TOPIC = "outbox-events";

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPublisher(OutboxRepository outboxRepository,
                           KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Scheduled method that polls the outbox table and publishes events to Kafka.
     *
     * Runs every 100ms. This is the polling interval -- the trade-off between
     * latency (how quickly events reach Kafka) and database load (how often
     * we query the outbox table).
     *
     * - 100ms: Good balance for most applications. Events reach Kafka within 100ms.
     * - 10ms:  Lower latency but higher DB load. Use for time-sensitive events.
     * - 1000ms: Lower DB load but higher latency. Acceptable for non-critical events.
     *
     * For near-zero latency, use Debezium CDC instead of polling.
     */
    @Scheduled(fixedDelay = 100) // Poll every 100 milliseconds
    public void publishPendingEvents() {
        // Query for all unpublished events, ordered by creation time
        List<OutboxEvent> pendingEvents = outboxRepository.findByPublishedFalseOrderByCreatedAtAsc();

        if (pendingEvents.isEmpty()) {
            return; // Nothing to publish -- exit quickly
        }

        log.info("Found {} pending outbox events to publish", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            try {
                // Publish to Kafka synchronously
                // Key = aggregateId (ensures all events for same entity go to same partition)
                // Value = the event payload (JSON)
                kafkaTemplate.send(
                        OUTBOX_TOPIC,
                        event.getAggregateId(),
                        event.getPayload()
                ).get(); // .get() blocks until Kafka acknowledges

                // Mark as published AFTER successful Kafka send
                event.setPublished(true);
                outboxRepository.save(event);

                log.info("Published outbox event: id={}, type={}, aggregateId={}",
                        event.getId(), event.getEventType(), event.getAggregateId());

            } catch (Exception e) {
                // If Kafka send fails, log the error and move to the next event.
                // The failed event will be retried on the next poll cycle.
                //
                // IMPORTANT: We do NOT mark the event as published.
                // This ensures at-least-once delivery.
                log.error("Failed to publish outbox event: id={}, error={}",
                        event.getId(), e.getMessage());

                // Break out of the loop to avoid publishing later events out of order.
                // If event E1 fails, we should not publish E2 before E1 (for the same aggregate).
                // In a more sophisticated implementation, you would only break for events
                // with the same aggregateId and continue with others.
                break;
            }
        }
    }
}
