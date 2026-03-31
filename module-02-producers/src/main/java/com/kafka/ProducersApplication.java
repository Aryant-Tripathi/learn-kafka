package com.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Module 02 - Producers Deep Dive
 *
 * This Spring Boot application demonstrates Kafka producer patterns including:
 * - Basic string producers (sync and async)
 * - JSON producers with custom/Jackson serializers
 * - Custom partitioning strategies
 * - Producer interceptors for logging and tracing
 * - Error handling and callback patterns
 *
 * Prerequisites:
 *   - A running Kafka broker on localhost:9092
 *   - Topics will be auto-created if broker allows (auto.create.topics.enable=true)
 *     or create them manually:
 *       kafka-topics --create --topic module02-basic-topic --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
 *       kafka-topics --create --topic module02-json-topic --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
 *       kafka-topics --create --topic module02-partitioned-topic --partitions 6 --replication-factor 1 --bootstrap-server localhost:9092
 *
 * REST Endpoints (see ProducerController for full list):
 *   POST /api/producer/basic/sync       - Send a string message synchronously
 *   POST /api/producer/basic/async      - Send a string message asynchronously
 *   POST /api/producer/json             - Send a JSON OrderEvent
 *   POST /api/producer/partitioned      - Send with custom partitioner
 *   GET  /api/producer/dead-letters     - View failed messages
 */
@SpringBootApplication
public class ProducersApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducersApplication.class, args);
    }
}
