package com.kafka.patterns.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * JPA Entity representing a row in the outbox_events table.
 *
 * THE OUTBOX PATTERN:
 * When a service needs to update its database AND publish a Kafka event,
 * it writes BOTH in the same database transaction. The outbox event is
 * stored in this table and later published to Kafka by the OutboxPublisher.
 *
 * TABLE SCHEMA:
 *   outbox_events (
 *     id             UUID PRIMARY KEY,       -- Unique event ID
 *     aggregate_type VARCHAR(255) NOT NULL,   -- Entity type (e.g., "Order")
 *     aggregate_id   VARCHAR(255) NOT NULL,   -- Entity ID (used as Kafka key)
 *     event_type     VARCHAR(255) NOT NULL,   -- Event discriminator
 *     payload        TEXT NOT NULL,            -- Full event data as JSON
 *     created_at     TIMESTAMP NOT NULL,       -- When the event was created
 *     published      BOOLEAN DEFAULT FALSE     -- Whether sent to Kafka
 *   )
 *
 * FIELD PURPOSES:
 *
 * - aggregateType: Determines which Kafka topic to publish to.
 *   Convention: "Order" -> "outbox-events" (or could be topic-per-type).
 *
 * - aggregateId: Used as the Kafka message key. This ensures all events
 *   for the same entity go to the same partition (ordering guarantee).
 *
 * - payload: The actual event data serialized as JSON. The publisher
 *   sends this as the Kafka message value without modification.
 *
 * - published: Flag indicating whether the event has been sent to Kafka.
 *   The OutboxPublisher queries for published=false, sends to Kafka,
 *   then sets published=true. In high-throughput systems, you would
 *   delete published events instead of flagging them.
 *
 * LIFECYCLE:
 * 1. Created (published=false) in the same transaction as the business write
 * 2. OutboxPublisher reads it (SELECT WHERE published=false)
 * 3. OutboxPublisher sends to Kafka
 * 4. OutboxPublisher sets published=true (or deletes the row)
 */
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {

    @Id
    @Column(name = "id", updatable = false, nullable = false)
    private String id;

    @Column(name = "aggregate_type", nullable = false)
    private String aggregateType;

    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "published", nullable = false)
    private boolean published;

    // Default constructor required by JPA
    public OutboxEvent() {
    }

    /**
     * Creates a new outbox event ready to be persisted.
     *
     * @param aggregateType The type of entity (e.g., "Order")
     * @param aggregateId   The entity ID (e.g., "ORD-12345")
     * @param eventType     The event type (e.g., "OrderCreated")
     * @param payload       The event data as JSON string
     */
    public OutboxEvent(String aggregateType, String aggregateId,
                       String eventType, String payload) {
        this.id = UUID.randomUUID().toString();
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.createdAt = Instant.now();
        this.published = false;
    }

    // --- Getters and Setters ---

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getAggregateType() {
        return aggregateType;
    }

    public void setAggregateType(String aggregateType) {
        this.aggregateType = aggregateType;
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

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public boolean isPublished() {
        return published;
    }

    public void setPublished(boolean published) {
        this.published = published;
    }

    @Override
    public String toString() {
        return String.format("OutboxEvent{id='%s', aggregateType='%s', aggregateId='%s', " +
                        "eventType='%s', published=%s, createdAt=%s}",
                id, aggregateType, aggregateId, eventType, published, createdAt);
    }
}
