package com.kafka.streams;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main entry point for the Kafka Streams module.
 *
 * This application demonstrates various Kafka Streams patterns:
 * - Word count (classic stateful streaming example)
 * - Stateful aggregation (order totals per customer)
 * - Windowed operations (tumbling window event counts)
 * - Joins (KStream-KTable enrichment)
 * - Interactive queries (REST endpoints to query state stores)
 *
 * Kafka Streams runs as a library within this Spring Boot application --
 * no separate cluster or framework is needed.
 */
@SpringBootApplication
public class KafkaStreamsApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaStreamsApplication.class, args);
    }
}
