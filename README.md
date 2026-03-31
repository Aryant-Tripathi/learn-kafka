# Learn Apache Kafka - Complete Course with Spring Boot

A comprehensive, hands-on Kafka learning project organized into 14 progressive modules. Each module contains detailed explanations, implementation guides with Mermaid diagrams, Spring Boot code examples, and assignments.

## Prerequisites

- Java 17+
- Maven 3.8+
- Docker & Docker Compose
- An IDE (IntelliJ IDEA recommended)

## Quick Start

```bash
# 1. Start Kafka and Kafka UI
docker-compose up -d

# 2. Verify Kafka is running
docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# 3. Open Kafka UI
open http://localhost:8080

# 4. Run any module
cd module-01-fundamentals
mvn spring-boot:run
```

## Course Curriculum

### Fundamentals (Modules 1-3)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 01](module-01-fundamentals/) | **Kafka Fundamentals & Setup** | Theory + Code | Core concepts, setup, first producer/consumer |
| [Module 02](module-02-producers/) | **Producers Deep Dive** | Theory + Code | Serialization, partitioning, acks, batching, compression |
| [Module 03](module-03-consumers/) | **Consumers & Consumer Groups** | Theory + Code | Consumer groups, offsets, rebalancing, error handling |

### Deep Internals (Module 4)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 04](module-04-internal-architecture/) | **Kafka Internal Architecture** | Theory (Deep) | Storage, replication, controller, zero-copy, why Kafka is fast |

### Advanced Patterns (Modules 5-6)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 05](module-05-advanced-producers/) | **Advanced Producer Patterns** | Theory + Code | Idempotent, transactional, exactly-once semantics |
| [Module 06](module-06-advanced-consumers/) | **Advanced Consumer Patterns** | Theory + Code | Retry, DLT, seek, manual assignment, backpressure |

### Ecosystem (Modules 7-9)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 07](module-07-kafka-streams/) | **Kafka Streams** | Theory + Code | KStream, KTable, windowing, joins, state stores |
| [Module 08](module-08-schema-registry/) | **Schema Registry & Serialization** | Theory + Code | Avro, schema evolution, compatibility modes |
| [Module 09](module-09-kafka-connect/) | **Kafka Connect** | Theory | Source/Sink connectors, SMTs, Debezium CDC |

### Infrastructure (Modules 10-11)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 10](module-10-security/) | **Kafka Security** | Theory | SSL/TLS, SASL, ACLs, encryption |
| [Module 11](module-11-kraft-mode/) | **KRaft Mode** | Theory | ZooKeeper-less Kafka, Raft consensus, migration |

### Cutting Edge (Module 12)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 12](module-12-share-consumers/) | **Share Consumers (KIP-932)** | Theory + Code | Share groups, per-record ack, task distribution |

### Production (Modules 13-14)

| Module | Topic | Type | Description |
|--------|-------|------|-------------|
| [Module 13](module-13-monitoring-operations/) | **Monitoring & Operations** | Theory | Metrics, Prometheus/Grafana, performance tuning |
| [Module 14](module-14-real-world-patterns/) | **Real-World Patterns** | Theory + Code | Event sourcing, CQRS, saga, outbox, testing |

## Each Module Contains

```
module-XX-name/
├── EXPLANATION.md      # Detailed teaching with Mermaid diagrams
├── IMPLEMENTATION.md   # Step-by-step implementation guide with diagrams
├── QUESTIONS.md        # Assignments, homework & challenges (BEGINNER/INTERMEDIATE/ADVANCED)
├── pom.xml             # Maven config (for code modules)
└── src/                # Spring Boot source code (for code modules)
    └── main/
        ├── java/       # Java source files
        └── resources/  # application.yml configs
```

## Module Port Mapping

Each Spring Boot module runs on a different port to avoid conflicts:

| Module | Port |
|--------|------|
| Module 01 - Fundamentals | 8081 |
| Module 02 - Producers | 8082 |
| Module 03 - Consumers | 8083 |
| Module 05 - Advanced Producers | 8085 |
| Module 06 - Advanced Consumers | 8086 |
| Module 07 - Kafka Streams | 8087 |
| Module 08 - Schema Registry | 8088 |
| Module 12 - Share Consumers | 8092 |
| Module 14 - Real-World Patterns | 8094 |
| Kafka UI | 8080 |

## Docker Services

| Service | Port | Purpose |
|---------|------|---------|
| Kafka (KRaft) | 9092 | Main Kafka broker |
| Kafka UI | 8080 | Web UI for Kafka management |
| Schema Registry* | 8081 | Avro/Protobuf/JSON schema management |
| Kafka Connect* | 8083 | Data integration framework |

*Uncomment in docker-compose.yml when needed for specific modules.

## Recommended Learning Path

```
Module 01 (Fundamentals)
    │
    ├── Module 02 (Producers) ──── Module 05 (Advanced Producers)
    │
    ├── Module 03 (Consumers) ──── Module 06 (Advanced Consumers) ──── Module 12 (Share Consumers)
    │
    ├── Module 04 (Internal Architecture)
    │
    ├── Module 07 (Kafka Streams)
    │
    ├── Module 08 (Schema Registry)
    │
    ├── Module 09 (Kafka Connect)
    │
    ├── Module 10 (Security)
    │
    ├── Module 11 (KRaft Mode)
    │
    ├── Module 13 (Monitoring & Operations)
    │
    └── Module 14 (Real-World Patterns)
```

## Key Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/reference/)
- [KIP-932: Share Groups](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932)
- [Confluent Developer](https://developer.confluent.io/)
- [Kafka Source Code (GitHub)](https://github.com/apache/kafka)
