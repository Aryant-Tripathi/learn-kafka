package com.kafka.schema;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Main entry point for the Schema Registry module.
 *
 * This application demonstrates:
 * - Avro schema definition and usage
 * - Producing messages with schema validation
 * - Consuming Avro-serialized messages
 * - Schema Registry integration for schema management
 * - REST endpoints for sending and querying events
 *
 * Prerequisites:
 * - Kafka broker running on localhost:9092
 * - Schema Registry running on localhost:8081
 * - Topic "user-events" created with appropriate partitions
 */
@SpringBootApplication
public class SchemaRegistryApplication {

    public static void main(String[] args) {
        SpringApplication.run(SchemaRegistryApplication.class, args);
    }
}
