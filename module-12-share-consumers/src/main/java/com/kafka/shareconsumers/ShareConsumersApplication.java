package com.kafka.shareconsumers;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * =============================================================================
 * Module 12 - Share Consumers (KIP-932)
 * =============================================================================
 *
 * This module demonstrates Kafka Share Groups, a new consumer group type
 * introduced in KIP-932 (Apache Kafka 4.0+) that brings queue semantics
 * to Kafka.
 *
 * KEY CONCEPT: Share Groups vs Consumer Groups
 * =============================================
 * In a traditional consumer group, each partition is assigned to exactly
 * one consumer. This limits parallelism to the number of partitions.
 *
 * In a share group, ALL consumers can read from ALL partitions. Records
 * are distributed among consumers (not broadcast), and each record is
 * acknowledged individually (not via offset commits).
 *
 * This is similar to how RabbitMQ or SQS work, but built into Kafka.
 *
 * Components in this module:
 * ==========================
 *   1. ShareConsumerConfig        - Configures KafkaShareConsumer properties
 *                                   (raw Kafka client, since Spring Kafka does
 *                                   not yet have native @ShareKafkaListener)
 *
 *   2. BasicShareConsumer         - A simple share consumer that runs in a
 *                                   background thread, polling and acknowledging
 *                                   records. Demonstrates the core API:
 *                                   subscribe(), poll(), acknowledge().
 *
 *   3. TaskDistributionConsumer   - A more sophisticated share consumer that
 *                                   implements a task queue pattern with
 *                                   failure classification (ACCEPT/RELEASE/REJECT)
 *                                   and processing simulation.
 *
 *   4. TaskProducer               - Produces Task objects to the Kafka topic.
 *                                   Uses the standard Spring Kafka KafkaTemplate
 *                                   (producers are unaffected by share groups).
 *
 *   5. Task                       - A POJO representing a unit of work (task ID,
 *                                   type, payload, priority, timestamp).
 *
 *   6. ShareConsumerController    - REST endpoints to submit tasks and view
 *                                   consumer status. Useful for interactive
 *                                   testing and demonstration.
 *
 * Prerequisites:
 * ==============
 *   - Apache Kafka 4.0+ running on localhost:9092
 *   - Share groups enabled on the broker (group.share.enable=true)
 *   - See docker-compose-share-groups.yml in IMPLEMENTATION.md
 *
 * Start the app:
 *   mvn spring-boot:run -pl module-12-share-consumers
 *
 * Then use the REST endpoints:
 *   POST http://localhost:8092/api/share/tasks/submit   - Submit a single task
 *   POST http://localhost:8092/api/share/tasks/batch     - Submit multiple tasks
 *   GET  http://localhost:8092/api/share/status           - View processing status
 *   POST http://localhost:8092/api/share/tasks/demo       - Generate demo tasks
 */
@SpringBootApplication
public class ShareConsumersApplication {

    public static void main(String[] args) {
        SpringApplication.run(ShareConsumersApplication.class, args);
    }
}
