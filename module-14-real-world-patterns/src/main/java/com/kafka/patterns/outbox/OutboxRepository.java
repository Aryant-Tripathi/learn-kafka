package com.kafka.patterns.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

/**
 * Spring Data JPA Repository for OutboxEvent entities.
 *
 * This repository provides the database access needed by the OutboxPublisher
 * to find unpublished events and mark them as published.
 *
 * KEY QUERY: findByPublishedFalseOrderByCreatedAtAsc()
 *
 * This returns all outbox events that have not yet been published to Kafka,
 * ordered by creation time (oldest first). This ordering ensures that events
 * are published in the order they were created, maintaining causal ordering.
 *
 * WHY ORDER BY createdAt ASC:
 * If the outbox contains events E1 (created at T1) and E2 (created at T2),
 * and E1 was created before E2, we must publish E1 first. This is especially
 * important when events for the same aggregate ID must be ordered.
 *
 * ALTERNATIVE: In production with high throughput, consider:
 * 1. Batch processing with LIMIT (e.g., findTop100ByPublishedFalse...)
 * 2. Deleting published events instead of flagging them
 * 3. Using Debezium CDC instead of polling (eliminates this repository)
 */
@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, String> {

    /**
     * Finds all unpublished outbox events, ordered by creation time.
     *
     * The OutboxPublisher calls this method on every poll cycle to find
     * events that need to be sent to Kafka.
     *
     * @return List of unpublished events, oldest first
     */
    List<OutboxEvent> findByPublishedFalseOrderByCreatedAtAsc();
}
