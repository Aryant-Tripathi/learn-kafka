package com.kafka.advancedconsumers;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Module 06 - Advanced Consumer Patterns
 *
 * This module demonstrates:
 * - Seek operations (to beginning, end, specific offset, timestamp)
 * - Manual partition assignment (assign vs subscribe)
 * - Non-blocking retry with @RetryableTopic
 * - Dead Letter Topics (DLT) with @DltHandler
 * - Custom error handlers with exception classification
 * - Pause/Resume for backpressure management
 * - Container lifecycle management (start/stop/pause/resume)
 *
 * Prerequisites:
 *   - Kafka broker running on localhost:9092
 *   - Topics: retryable-orders, seek-demo-topic, manual-assign-topic
 *   - Retry topics are auto-created by @RetryableTopic
 *
 * Start the application and use the REST endpoints to test each pattern.
 */
@SpringBootApplication
public class AdvancedConsumersApplication {

    public static void main(String[] args) {
        SpringApplication.run(AdvancedConsumersApplication.class, args);
    }
}
