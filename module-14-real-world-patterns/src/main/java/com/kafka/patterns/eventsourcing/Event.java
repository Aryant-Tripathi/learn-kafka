package com.kafka.patterns.eventsourcing;

import java.time.Instant;
import java.util.UUID;

/**
 * Base class for all domain events in the event sourcing pattern.
 *
 * Every event has:
 * - eventId:      Unique identifier for this event instance (for deduplication)
 * - aggregateId:  The ID of the entity this event belongs to (used as Kafka key)
 * - eventType:    Discriminator string for polymorphic deserialization
 * - version:      Sequence number within the aggregate (for ordering verification)
 * - timestamp:    When the event occurred in the real world
 *
 * DESIGN DECISIONS:
 *
 * 1. aggregateId as Kafka key:
 *    All events for the same aggregate go to the same partition.
 *    This guarantees ordering per aggregate (critical for correct state rebuilding).
 *
 * 2. eventId for idempotency:
 *    If a producer retries and publishes the same event twice,
 *    consumers can deduplicate using the eventId.
 *
 * 3. version for consistency:
 *    When rebuilding an aggregate, we can verify that events are
 *    applied in the correct order (version 1, 2, 3, ...).
 *    Note: Kafka does not enforce versioning -- this is application-level.
 *
 * 4. Immutability:
 *    Once an event is created, it should NEVER be modified.
 *    Events are facts that happened -- you cannot change the past.
 *    If a correction is needed, publish a new compensating event.
 */
public class Event {

    private String eventId;
    private String aggregateId;
    private String eventType;
    private int version;
    private Instant timestamp;

    // Default constructor required for Jackson deserialization
    public Event() {
    }

    /**
     * Creates a new event with an auto-generated eventId and current timestamp.
     *
     * @param aggregateId The ID of the aggregate this event belongs to
     * @param eventType   The type discriminator (e.g., "OrderCreated", "PaymentReceived")
     * @param version     The sequence number within the aggregate
     */
    public Event(String aggregateId, String eventType, int version) {
        this.eventId = UUID.randomUUID().toString();
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.version = version;
        this.timestamp = Instant.now();
    }

    // --- Getters and Setters ---

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getAggregateId() {
        return aggregateId;
    }

    public void setAggregateId(String aggregateId) {
        this.aggregateId = aggregateId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return String.format("Event{eventId='%s', aggregateId='%s', eventType='%s', version=%d, timestamp=%s}",
                eventId, aggregateId, eventType, version, timestamp);
    }
}
