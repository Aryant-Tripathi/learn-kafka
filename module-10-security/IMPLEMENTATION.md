# Module 10 - Kafka Security: Implementation Guide

## Table of Contents

1. [Generating SSL Certificates](#generating-ssl-certificates)
2. [Configuring Kafka Broker for SSL](#configuring-kafka-broker-for-ssl)
3. [Configuring Spring Boot Client for SSL](#configuring-spring-boot-client-for-ssl)
4. [Setting Up SASL/SCRAM Authentication](#setting-up-saslscram-authentication)
5. [Creating ACLs](#creating-acls)
6. [Testing Secure Connections](#testing-secure-connections)

---

## Generating SSL Certificates

This section walks through creating a complete Certificate Authority and generating certificates for brokers and clients.

### Certificate Generation Pipeline

```mermaid
graph TB
    subgraph "Step 1: Create CA"
        CA_KEY[Generate CA<br/>Private Key] --> CA_CERT[Create CA<br/>Certificate]
    end

    subgraph "Step 2: Broker Certificates"
        BKS[Create Broker<br/>Keystore] --> BCSR[Generate Broker<br/>CSR]
        BCSR --> BSIGN[CA Signs Broker<br/>Certificate]
        BSIGN --> BIMPORT[Import CA + Signed Cert<br/>into Broker Keystore]
    end

    subgraph "Step 3: Client Certificates (mTLS)"
        CKS[Create Client<br/>Keystore] --> CCSR[Generate Client<br/>CSR]
        CCSR --> CSIGN[CA Signs Client<br/>Certificate]
        CSIGN --> CIMPORT[Import CA + Signed Cert<br/>into Client Keystore]
    end

    subgraph "Step 4: Truststores"
        BTS[Create Broker<br/>Truststore with CA cert]
        CTS[Create Client<br/>Truststore with CA cert]
    end

    CA_CERT --> BSIGN
    CA_CERT --> CSIGN
    CA_CERT --> BTS
    CA_CERT --> CTS

    style CA_CERT fill:#f44336,color:#fff
    style BIMPORT fill:#4CAF50,color:#fff
    style CIMPORT fill:#2196F3,color:#fff
```

### Complete Certificate Generation Script

Create a file called `generate-certs.sh`:

```bash
#!/bin/bash
# generate-certs.sh - Generate SSL certificates for Kafka

set -e

# Configuration
PASSWORD="kafka-security-password"
VALIDITY=365
CA_CN="Kafka-Security-CA"
BROKER_CN="kafka-broker"
CLIENT_CN="kafka-client"
CERT_DIR="./certs"

mkdir -p "$CERT_DIR"
cd "$CERT_DIR"

echo "========================================"
echo "Step 1: Generate Certificate Authority"
echo "========================================"

# Generate CA key pair
openssl req -new -x509 \
  -keyout ca-key.pem \
  -out ca-cert.pem \
  -days $VALIDITY \
  -subj "/CN=$CA_CN/O=KafkaCourse/L=Learning" \
  -passout pass:$PASSWORD

echo "CA certificate created: ca-cert.pem"

echo "========================================"
echo "Step 2: Generate Broker Keystore & Cert"
echo "========================================"

# Create broker keystore with a key pair
keytool -genkeypair \
  -alias broker \
  -keyalg RSA \
  -keysize 2048 \
  -keystore kafka.broker.keystore.jks \
  -validity $VALIDITY \
  -storepass $PASSWORD \
  -keypass $PASSWORD \
  -dname "CN=$BROKER_CN,O=KafkaCourse,L=Learning" \
  -ext SAN=dns:localhost,dns:kafka,dns:kafka-broker,ip:127.0.0.1

# Generate a Certificate Signing Request (CSR) for the broker
keytool -certreq \
  -alias broker \
  -keystore kafka.broker.keystore.jks \
  -file broker-csr.pem \
  -storepass $PASSWORD \
  -keypass $PASSWORD \
  -ext SAN=dns:localhost,dns:kafka,dns:kafka-broker,ip:127.0.0.1

# Sign the broker certificate with the CA
openssl x509 -req \
  -in broker-csr.pem \
  -CA ca-cert.pem \
  -CAkey ca-key.pem \
  -CAcreateserial \
  -out broker-cert-signed.pem \
  -days $VALIDITY \
  -passin pass:$PASSWORD \
  -extensions v3_req \
  -extfile <(printf "[v3_req]\nsubjectAltName=DNS:localhost,DNS:kafka,DNS:kafka-broker,IP:127.0.0.1")

# Import the CA certificate into the broker keystore
keytool -importcert \
  -alias ca-root \
  -file ca-cert.pem \
  -keystore kafka.broker.keystore.jks \
  -storepass $PASSWORD \
  -noprompt

# Import the signed broker certificate into the broker keystore
keytool -importcert \
  -alias broker \
  -file broker-cert-signed.pem \
  -keystore kafka.broker.keystore.jks \
  -storepass $PASSWORD \
  -noprompt

echo "Broker keystore created: kafka.broker.keystore.jks"

echo "========================================"
echo "Step 3: Generate Client Keystore (mTLS)"
echo "========================================"

# Create client keystore with a key pair
keytool -genkeypair \
  -alias client \
  -keyalg RSA \
  -keysize 2048 \
  -keystore kafka.client.keystore.jks \
  -validity $VALIDITY \
  -storepass $PASSWORD \
  -keypass $PASSWORD \
  -dname "CN=$CLIENT_CN,O=KafkaCourse,L=Learning"

# Generate CSR for the client
keytool -certreq \
  -alias client \
  -keystore kafka.client.keystore.jks \
  -file client-csr.pem \
  -storepass $PASSWORD \
  -keypass $PASSWORD

# Sign the client certificate with the CA
openssl x509 -req \
  -in client-csr.pem \
  -CA ca-cert.pem \
  -CAkey ca-key.pem \
  -CAcreateserial \
  -out client-cert-signed.pem \
  -days $VALIDITY \
  -passin pass:$PASSWORD

# Import CA cert into client keystore
keytool -importcert \
  -alias ca-root \
  -file ca-cert.pem \
  -keystore kafka.client.keystore.jks \
  -storepass $PASSWORD \
  -noprompt

# Import signed client cert into client keystore
keytool -importcert \
  -alias client \
  -file client-cert-signed.pem \
  -keystore kafka.client.keystore.jks \
  -storepass $PASSWORD \
  -noprompt

echo "Client keystore created: kafka.client.keystore.jks"

echo "========================================"
echo "Step 4: Generate Truststores"
echo "========================================"

# Create broker truststore (contains CA cert)
keytool -importcert \
  -alias ca-root \
  -file ca-cert.pem \
  -keystore kafka.broker.truststore.jks \
  -storepass $PASSWORD \
  -noprompt

# Create client truststore (contains CA cert)
keytool -importcert \
  -alias ca-root \
  -file ca-cert.pem \
  -keystore kafka.client.truststore.jks \
  -storepass $PASSWORD \
  -noprompt

echo "Truststores created."

echo "========================================"
echo "Step 5: Verify"
echo "========================================"

echo ""
echo "Broker keystore contents:"
keytool -list -keystore kafka.broker.keystore.jks -storepass $PASSWORD

echo ""
echo "Client keystore contents:"
keytool -list -keystore kafka.client.keystore.jks -storepass $PASSWORD

echo ""
echo "Broker truststore contents:"
keytool -list -keystore kafka.broker.truststore.jks -storepass $PASSWORD

echo ""
echo "Generated files:"
ls -la *.jks *.pem

echo ""
echo "Done! All certificates generated in $CERT_DIR/"
```

### Running the Script

```bash
chmod +x generate-certs.sh
./generate-certs.sh
```

### Generated Files Summary

| File | Purpose | Used By |
|------|---------|---------|
| `ca-cert.pem` | CA certificate (public) | Reference |
| `ca-key.pem` | CA private key (secret!) | Signing only |
| `kafka.broker.keystore.jks` | Broker identity | Broker |
| `kafka.broker.truststore.jks` | Broker trust anchors | Broker |
| `kafka.client.keystore.jks` | Client identity (mTLS) | Client |
| `kafka.client.truststore.jks` | Client trust anchors | Client |

---

## Configuring Kafka Broker for SSL

### Docker Compose with SSL

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka-ssl:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka-ssl
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "9093:9093"
    volumes:
      - ./certs:/etc/kafka/secrets
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181

      # Listeners: PLAINTEXT for internal, SSL for clients
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,SSL://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-ssl:9092,SSL://localhost:9093
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,SSL:SSL

      # SSL Configuration
      KAFKA_SSL_KEYSTORE_LOCATION: /etc/kafka/secrets/kafka.broker.keystore.jks
      KAFKA_SSL_KEYSTORE_PASSWORD: kafka-security-password
      KAFKA_SSL_KEY_PASSWORD: kafka-security-password
      KAFKA_SSL_TRUSTSTORE_LOCATION: /etc/kafka/secrets/kafka.broker.truststore.jks
      KAFKA_SSL_TRUSTSTORE_PASSWORD: kafka-security-password

      # mTLS: require client certificates
      KAFKA_SSL_CLIENT_AUTH: required
      # Options: required (mTLS), requested (optional mTLS), none (one-way TLS)

      # TLS protocol versions
      KAFKA_SSL_ENABLED_PROTOCOLS: TLSv1.2,TLSv1.3

      # Other settings
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

### SSL Setup Flow

```mermaid
graph TB
    subgraph "Docker Compose"
        ZK[ZooKeeper<br/>:2181]
        B[Kafka Broker<br/>:9092 PLAINTEXT<br/>:9093 SSL]

        ZK --> B
    end

    subgraph "Mounted Volumes"
        KS[broker.keystore.jks]
        TS[broker.truststore.jks]
        KS --> B
        TS --> B
    end

    subgraph "Clients"
        PC[Producer<br/>SSL + mTLS]
        CC[Consumer<br/>SSL + mTLS]

        PC -->|:9093 SSL| B
        CC -->|:9093 SSL| B
    end

    style B fill:#2196F3,color:#fff
    style PC fill:#4CAF50,color:#fff
    style CC fill:#FF9800,color:#fff
```

### Starting and Testing

```bash
# Start the cluster
docker compose -f docker-compose-ssl.yml up -d

# Test SSL connection with openssl
openssl s_client -connect localhost:9093 \
  -CAfile certs/ca-cert.pem \
  -cert certs/client-cert-signed.pem \
  -key certs/ca-key.pem

# Test with kafka-console-producer using SSL
# First create a client properties file
cat > certs/client-ssl.properties << 'EOF'
security.protocol=SSL
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
ssl.keystore.location=/etc/kafka/secrets/kafka.client.keystore.jks
ssl.keystore.password=kafka-security-password
ssl.key.password=kafka-security-password
EOF

# Produce a message via SSL
docker exec kafka-ssl kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic ssl-test \
  --producer.config /etc/kafka/secrets/client-ssl.properties \
  <<< "Hello from SSL!"

# Consume via SSL
docker exec kafka-ssl kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic ssl-test \
  --from-beginning \
  --consumer.config /etc/kafka/secrets/client-ssl.properties
```

---

## Configuring Spring Boot Client for SSL

### application.yml Configuration

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9093
    security:
      protocol: SSL
    ssl:
      trust-store-location: classpath:certs/kafka.client.truststore.jks
      trust-store-password: kafka-security-password
      trust-store-type: JKS
      key-store-location: classpath:certs/kafka.client.keystore.jks
      key-store-password: kafka-security-password
      key-password: kafka-security-password
      key-store-type: JKS

    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      group-id: ssl-consumer-group
      auto-offset-reset: earliest
```

### Spring Boot SSL Configuration Flow

```mermaid
graph LR
    subgraph "Spring Boot Application"
        APP[Application]
        CFG[application.yml]
        KS[client.keystore.jks<br/>in classpath]
        TS[client.truststore.jks<br/>in classpath]

        CFG --> APP
        KS --> APP
        TS --> APP
    end

    subgraph "Kafka Broker"
        B[Broker :9093<br/>SSL Listener]
    end

    APP -->|"mTLS: client cert + server verification"| B

    style APP fill:#4CAF50,color:#fff
    style B fill:#2196F3,color:#fff
```

### Programmatic SSL Configuration (Alternative)

```java
@Configuration
public class KafkaSecurityConfig {

    @Bean
    public Map<String, Object> sslProducerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9093");
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "/path/to/client.truststore.jks");
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "kafka-security-password");
        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "/path/to/client.keystore.jks");
        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "kafka-security-password");
        props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, "kafka-security-password");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return props;
    }

    @Bean
    public ProducerFactory<String, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(sslProducerConfigs());
    }

    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

### SASL/SCRAM with Spring Boot

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9094
    security:
      protocol: SASL_SSL
    ssl:
      trust-store-location: classpath:certs/kafka.client.truststore.jks
      trust-store-password: kafka-security-password
    properties:
      sasl.mechanism: SCRAM-SHA-512
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="alice"
        password="alice-secret";
```

---

## Setting Up SASL/SCRAM Authentication

### Docker Compose with SASL/SCRAM

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper-scram
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka-scram:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka-scram
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "9094:9094"
    volumes:
      - ./certs:/etc/kafka/secrets
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper-scram:2181

      # Listeners
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,SASL_SSL://0.0.0.0:9094
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka-scram:9092,SASL_SSL://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,SASL_SSL:SASL_SSL

      # SASL Configuration
      KAFKA_SASL_ENABLED_MECHANISMS: SCRAM-SHA-512
      KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL: SCRAM-SHA-512

      # JAAS config for inter-broker communication
      KAFKA_LISTENER_NAME_SASL__SSL_SCRAM-SHA-512_SASL_JAAS_CONFIG: |
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="admin"
        password="admin-secret";

      # SSL Configuration
      KAFKA_SSL_KEYSTORE_LOCATION: /etc/kafka/secrets/kafka.broker.keystore.jks
      KAFKA_SSL_KEYSTORE_PASSWORD: kafka-security-password
      KAFKA_SSL_KEY_PASSWORD: kafka-security-password
      KAFKA_SSL_TRUSTSTORE_LOCATION: /etc/kafka/secrets/kafka.broker.truststore.jks
      KAFKA_SSL_TRUSTSTORE_PASSWORD: kafka-security-password

      # Authorization
      KAFKA_AUTHORIZER_CLASS_NAME: kafka.security.authorizer.AclAuthorizer
      KAFKA_SUPER_USERS: User:admin
      KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

### SCRAM User Setup Flow

```mermaid
graph TB
    subgraph "Setup Phase"
        A[Start ZooKeeper + Kafka] --> B[Create SCRAM credentials<br/>in ZooKeeper]
        B --> C[Create ACLs for users]
        C --> D[Test with clients]
    end

    subgraph "ZooKeeper"
        ZK_CRED["/config/users/alice<br/>{SCRAM-SHA-512 credentials}"]
        ZK_CRED2["/config/users/bob<br/>{SCRAM-SHA-512 credentials}"]
    end

    B --> ZK_CRED
    B --> ZK_CRED2

    style B fill:#4CAF50,color:#fff
    style C fill:#FF9800,color:#fff
```

### Step-by-Step SCRAM Setup

```bash
# Step 1: Start the cluster
docker compose -f docker-compose-scram.yml up -d

# Step 2: Create admin SCRAM credentials (must match JAAS config)
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter \
  --add-config 'SCRAM-SHA-512=[password=admin-secret]' \
  --entity-type users \
  --entity-name admin

# Step 3: Create application user credentials
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter \
  --add-config 'SCRAM-SHA-512=[password=alice-secret]' \
  --entity-type users \
  --entity-name alice

docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter \
  --add-config 'SCRAM-SHA-512=[password=bob-secret]' \
  --entity-type users \
  --entity-name bob

# Step 4: Verify credentials were created
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --describe \
  --entity-type users

# Step 5: Create a client properties file for the admin user
cat > certs/admin-scram.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="admin" \
  password="admin-secret";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

# Step 6: Create a test topic using the admin user
docker exec kafka-scram kafka-topics \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --create --topic secure-orders \
  --partitions 3 \
  --replication-factor 1

echo "SCRAM setup complete!"
```

---

## Creating ACLs

### ACL Setup for Producer and Consumer

```mermaid
graph TB
    subgraph "ACL Configuration"
        ADMIN[Admin User<br/>super.user]

        ADMIN -->|creates ACLs| ACL1["alice: Write + Describe<br/>on Topic: secure-orders"]
        ADMIN -->|creates ACLs| ACL2["bob: Read + Describe<br/>on Topic: secure-orders"]
        ADMIN -->|creates ACLs| ACL3["bob: Read<br/>on Group: order-consumers"]
    end

    subgraph "Runtime"
        ALICE[Producer: alice] -->|Write| T[Topic: secure-orders]
        T -->|Read| BOB[Consumer: bob<br/>Group: order-consumers]
    end

    ACL1 -.-> ALICE
    ACL2 -.-> BOB
    ACL3 -.-> BOB

    style ADMIN fill:#f44336,color:#fff
    style ALICE fill:#4CAF50,color:#fff
    style BOB fill:#2196F3,color:#fff
```

### Step-by-Step ACL Creation

```bash
# Create admin properties file for ACL management
cat > certs/admin-scram.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="admin" \
  password="admin-secret";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

# --- ACLs for alice (Producer) ---

# Allow alice to write to the 'secure-orders' topic
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:alice \
  --operation Write \
  --operation Describe \
  --topic secure-orders

# Allow alice to use idempotent producer (needed for idempotence)
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:alice \
  --operation IdempotentWrite \
  --cluster

# --- ACLs for bob (Consumer) ---

# Allow bob to read from the 'secure-orders' topic
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:bob \
  --operation Read \
  --operation Describe \
  --topic secure-orders

# Allow bob to use the 'order-consumers' consumer group
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:bob \
  --operation Read \
  --group order-consumers

# --- Verify ACLs ---
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --list
```

### Testing ACLs

```bash
# Create alice's client properties
cat > certs/alice-scram.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="alice" \
  password="alice-secret";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

# Create bob's client properties
cat > certs/bob-scram.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="bob" \
  password="bob-secret";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

# Test: alice produces (should succeed)
docker exec kafka-scram bash -c 'echo "Order from Alice" | kafka-console-producer \
  --bootstrap-server localhost:9094 \
  --topic secure-orders \
  --producer.config /etc/kafka/secrets/alice-scram.properties'

# Test: bob consumes (should succeed)
docker exec kafka-scram kafka-console-consumer \
  --bootstrap-server localhost:9094 \
  --topic secure-orders \
  --from-beginning \
  --group order-consumers \
  --consumer.config /etc/kafka/secrets/bob-scram.properties \
  --max-messages 1

# Test: bob tries to produce (should FAIL - no Write ACL)
docker exec kafka-scram bash -c 'echo "Unauthorized!" | kafka-console-producer \
  --bootstrap-server localhost:9094 \
  --topic secure-orders \
  --producer.config /etc/kafka/secrets/bob-scram.properties'
# Expected: TopicAuthorizationException

# Test: alice tries to consume (should FAIL - no Read ACL)
docker exec kafka-scram kafka-console-consumer \
  --bootstrap-server localhost:9094 \
  --topic secure-orders \
  --from-beginning \
  --group some-group \
  --consumer.config /etc/kafka/secrets/alice-scram.properties \
  --max-messages 1
# Expected: TopicAuthorizationException or GroupAuthorizationException
```

---

## Testing Secure Connections

### Comprehensive Security Test Script

```bash
#!/bin/bash
# test-security.sh - Verify Kafka security setup

BOOTSTRAP="localhost:9094"
ADMIN_CONFIG="/etc/kafka/secrets/admin-scram.properties"
ALICE_CONFIG="/etc/kafka/secrets/alice-scram.properties"
BOB_CONFIG="/etc/kafka/secrets/bob-scram.properties"
TOPIC="secure-orders"

echo "=== Kafka Security Test Suite ==="
echo ""

# Test 1: Verify SSL endpoint is listening
echo "Test 1: SSL endpoint connectivity"
if openssl s_client -connect localhost:9094 </dev/null 2>/dev/null | grep -q "CONNECTED"; then
  echo "  PASS: SSL endpoint is reachable"
else
  echo "  FAIL: Cannot connect to SSL endpoint"
fi

# Test 2: Admin can list topics
echo ""
echo "Test 2: Admin can list topics"
RESULT=$(docker exec kafka-scram kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --command-config $ADMIN_CONFIG \
  --list 2>&1)
if echo "$RESULT" | grep -q "$TOPIC"; then
  echo "  PASS: Admin can see '$TOPIC'"
else
  echo "  FAIL: Admin cannot list topics: $RESULT"
fi

# Test 3: Alice can produce
echo ""
echo "Test 3: Alice can produce to $TOPIC"
RESULT=$(docker exec kafka-scram bash -c "echo 'test-message' | kafka-console-producer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --producer.config $ALICE_CONFIG 2>&1")
if [ $? -eq 0 ]; then
  echo "  PASS: Alice produced successfully"
else
  echo "  FAIL: Alice cannot produce: $RESULT"
fi

# Test 4: Bob can consume
echo ""
echo "Test 4: Bob can consume from $TOPIC"
RESULT=$(docker exec kafka-scram kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --from-beginning \
  --group order-consumers \
  --consumer.config $BOB_CONFIG \
  --max-messages 1 \
  --timeout-ms 10000 2>&1)
if echo "$RESULT" | grep -q "test-message"; then
  echo "  PASS: Bob consumed successfully"
else
  echo "  FAIL: Bob cannot consume: $RESULT"
fi

# Test 5: Bob cannot produce (authorization check)
echo ""
echo "Test 5: Bob CANNOT produce to $TOPIC (authorization)"
RESULT=$(docker exec kafka-scram bash -c "echo 'unauthorized' | kafka-console-producer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --producer.config $BOB_CONFIG 2>&1")
if echo "$RESULT" | grep -qi "authorization\|not authorized"; then
  echo "  PASS: Bob correctly denied write access"
else
  echo "  WARN: Expected authorization error, got: $RESULT"
fi

# Test 6: Invalid credentials rejected
echo ""
echo "Test 6: Invalid credentials are rejected"
cat > /tmp/bad-creds.properties << 'INNEREOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="alice" \
  password="wrong-password";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
INNEREOF
docker cp /tmp/bad-creds.properties kafka-scram:/tmp/bad-creds.properties

RESULT=$(docker exec kafka-scram kafka-topics \
  --bootstrap-server $BOOTSTRAP \
  --command-config /tmp/bad-creds.properties \
  --list 2>&1)
if echo "$RESULT" | grep -qi "authentication\|failed\|error"; then
  echo "  PASS: Invalid credentials correctly rejected"
else
  echo "  WARN: Expected auth failure, got: $RESULT"
fi

echo ""
echo "=== Test Suite Complete ==="
```

### Security Verification Checklist

```mermaid
graph TB
    subgraph "Security Verification"
        S1[SSL Endpoint<br/>Reachable?] -->|Yes| S2[Certificate<br/>Valid?]
        S2 -->|Yes| S3[Authentication<br/>Working?]
        S3 -->|Yes| S4[Authorization<br/>Enforced?]
        S4 -->|Yes| S5[Invalid Credentials<br/>Rejected?]
        S5 -->|Yes| S6[Unauthorized Operations<br/>Denied?]
        S6 -->|Yes| PASS[All Checks Passed]

        S1 -->|No| F1[Check listener config<br/>and port mapping]
        S2 -->|No| F2[Check certificates<br/>and truststores]
        S3 -->|No| F3[Check SASL config<br/>and credentials]
        S4 -->|No| F4[Check ACLs and<br/>authorizer config]
        S5 -->|No| F5[Check JAAS config<br/>and SASL mechanism]
        S6 -->|No| F6[Check ACL rules<br/>and super.users]
    end

    style PASS fill:#4CAF50,color:#fff
    style F1 fill:#f44336,color:#fff
    style F2 fill:#f44336,color:#fff
    style F3 fill:#f44336,color:#fff
    style F4 fill:#f44336,color:#fff
    style F5 fill:#f44336,color:#fff
    style F6 fill:#f44336,color:#fff
```

---

## Tear Down

```bash
# Stop all containers
docker compose -f docker-compose-ssl.yml down -v
docker compose -f docker-compose-scram.yml down -v

# Clean up certificates (optional)
rm -rf certs/
```
