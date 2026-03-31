package com.kafka.fundamentals;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Module 01 - Kafka Fundamentals Application
 *
 * This is the entry point for the Spring Boot application.
 * It bootstraps the Spring context which will:
 *   1. Create Kafka producer and consumer beans (see KafkaConfig.java)
 *   2. Start the @KafkaListener consumer threads automatically
 *   3. Start the embedded web server for REST endpoints
 *
 * Prerequisites:
 *   - Kafka must be running on localhost:9092 (use: docker compose up -d)
 *   - Configuration is in src/main/resources/application.yml
 *
 * How to run:
 *   - From IDE: Run this class directly
 *   - From CLI: mvn spring-boot:run -pl module-01-fundamentals
 *
 * After starting, test with:
 *   curl -X POST "http://localhost:8081/api/kafka/send?message=Hello"
 */
@SpringBootApplication
public class FundamentalsApplication {

    public static void main(String[] args) {
        SpringApplication.run(FundamentalsApplication.class, args);
    }
}
