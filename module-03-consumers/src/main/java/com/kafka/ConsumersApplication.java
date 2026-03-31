package com.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * =============================================================================
 * Module 03 - Consumers & Consumer Groups
 * =============================================================================
 *
 * This module teaches Kafka consumer fundamentals through working examples:
 *
 *   1. BasicConsumer          - Simple @KafkaListener with auto-wired defaults
 *   2. ManualOffsetConsumer   - Manual acknowledgment for at-least-once delivery
 *   3. BatchConsumer          - Processing multiple records per poll() in bulk
 *   4. ConsumerGroupDemo      - Multiple listeners in the same group to show
 *                               partition assignment and rebalancing behavior
 *   5. CustomRebalanceListener - Hook into rebalance events (revoked/assigned)
 *   6. ErrorHandlingConfig    - Dead Letter Topics and retry policies
 *
 * Prerequisites:
 *   - Kafka broker running on localhost:9092 (see root docker-compose.yml)
 *   - Topics created (the application auto-creates them via KafkaConsumerConfig)
 *
 * Start the app:
 *   mvn spring-boot:run -pl module-03-consumers
 *
 * Then use the REST endpoints (ConsumerController) to produce test messages
 * and observe consumer behavior in the logs.
 */
@SpringBootApplication
public class ConsumersApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumersApplication.class, args);
    }
}
