package com.kafka.advancedproducers;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Module 05 - Advanced Producer Patterns
 *
 * This module demonstrates:
 * - Idempotent producers (PID + sequence number deduplication)
 * - Transactional producers (atomic multi-partition writes)
 * - Message headers for metadata propagation
 * - Retry strategies with exponential backoff
 * - Performance tuning via batching, compression, and linger.ms
 *
 * Prerequisites:
 *   - Kafka broker running on localhost:9092
 *   - Topics: idempotent-demo-topic, orders-topic, notifications-topic, headers-demo-topic
 *
 * Start the application and use the REST endpoints to test each producer pattern.
 */
@SpringBootApplication
public class AdvancedProducersApplication {

    public static void main(String[] args) {
        SpringApplication.run(AdvancedProducersApplication.class, args);
    }
}
