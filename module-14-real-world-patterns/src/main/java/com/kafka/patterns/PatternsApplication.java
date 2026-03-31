package com.kafka.patterns;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Module 14 - Real-World Patterns Application
 *
 * This application demonstrates three fundamental Kafka patterns:
 *
 * 1. EVENT SOURCING: Store every state change as an immutable event.
 *    The current state is derived by replaying all events for an entity.
 *    See: eventsourcing/ package
 *
 * 2. OUTBOX PATTERN: Solve the dual-write problem by writing business
 *    data and events in the same database transaction. A separate
 *    publisher process reads the outbox table and publishes to Kafka.
 *    See: outbox/ package
 *
 * 3. SAGA PATTERN: Coordinate distributed transactions across multiple
 *    services using an orchestrator that manages the sequence of steps
 *    and handles compensation (rollback) on failure.
 *    See: saga/ package
 *
 * All patterns are exposed via REST endpoints in the controller/ package.
 *
 * Prerequisites:
 *   - Kafka running on localhost:9092 (use docker-compose from project root)
 *   - H2 database (embedded, auto-configured)
 *
 * @EnableScheduling is required for the OutboxPublisher's @Scheduled method
 * that polls the outbox table at regular intervals.
 */
@SpringBootApplication
@EnableScheduling
public class PatternsApplication {

    public static void main(String[] args) {
        SpringApplication.run(PatternsApplication.class, args);
    }
}
