# Module 10 - Kafka Security

## Table of Contents

1. [Security Overview](#security-overview)
2. [Encryption in Transit (SSL/TLS)](#encryption-in-transit-ssltls)
3. [Authentication](#authentication)
4. [Authorization (ACLs)](#authorization-acls)
5. [Encryption at Rest](#encryption-at-rest)
6. [Security Best Practices](#security-best-practices)
7. [Multi-Tenancy Security](#multi-tenancy-security)
8. [Audit Logging](#audit-logging)

---

## Security Overview

By default, Kafka has **no security** -- there is no authentication, no authorization, and no encryption. Any client that can reach the broker can produce to or consume from any topic. In production environments, you must configure security across three pillars.

### The Three Pillars of Kafka Security

```mermaid
graph TB
    subgraph "Kafka Security Pillars"
        subgraph "1. Encryption"
            E1[SSL/TLS in Transit]
            E2[Encryption at Rest]
        end

        subgraph "2. Authentication"
            A1[SSL/mTLS]
            A2[SASL/PLAIN]
            A3[SASL/SCRAM]
            A4[SASL/GSSAPI<br/>Kerberos]
            A5[SASL/OAUTHBEARER]
        end

        subgraph "3. Authorization"
            Z1[ACLs]
            Z2[RBAC - Confluent]
        end
    end

    Client[Kafka Client] -->|Who are you?| A1
    Client -->|Can I see this?| Z1
    Client -->|Is it encrypted?| E1

    style E1 fill:#2196F3,color:#fff
    style A1 fill:#4CAF50,color:#fff
    style A2 fill:#4CAF50,color:#fff
    style A3 fill:#4CAF50,color:#fff
    style A4 fill:#4CAF50,color:#fff
    style A5 fill:#4CAF50,color:#fff
    style Z1 fill:#FF9800,color:#fff
    style Z2 fill:#FF9800,color:#fff
```

### Security Layers in a Kafka Cluster

```mermaid
graph LR
    subgraph "Client"
        P[Producer / Consumer]
    end

    subgraph "Network"
        FW[Firewall]
        TLS[TLS Encryption]
    end

    subgraph "Kafka Broker"
        AUTH[Authentication Layer<br/>SASL / mTLS]
        AUTHZ[Authorization Layer<br/>ACLs]
        PROC[Request Processing]
        DISK[Disk Storage<br/>Encryption at Rest]
    end

    P --> FW
    FW --> TLS
    TLS --> AUTH
    AUTH -->|Identity established| AUTHZ
    AUTHZ -->|Permission granted| PROC
    PROC --> DISK

    style TLS fill:#2196F3,color:#fff
    style AUTH fill:#4CAF50,color:#fff
    style AUTHZ fill:#FF9800,color:#fff
    style DISK fill:#9C27B0,color:#fff
```

### Kafka Listeners and Security Protocols

Kafka brokers expose **listeners**, each with a **security protocol**:

| Protocol | Encryption | Authentication |
|----------|-----------|----------------|
| `PLAINTEXT` | No | No |
| `SSL` | Yes (TLS) | Optional (mTLS) |
| `SASL_PLAINTEXT` | No | Yes (SASL) |
| `SASL_SSL` | Yes (TLS) | Yes (SASL) |

**Best practice:** Use `SASL_SSL` for all client-facing listeners in production.

```properties
# Broker configuration with multiple listeners
listeners=PLAINTEXT://0.0.0.0:9092,SSL://0.0.0.0:9093,SASL_SSL://0.0.0.0:9094
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_SSL:SASL_SSL
inter.broker.listener.name=SASL_SSL
```

---

## Encryption in Transit (SSL/TLS)

SSL/TLS encrypts all data transmitted between clients and brokers, and between brokers themselves.

### SSL/TLS Concepts

| Term | Description |
|------|-------------|
| **Keystore** | Contains the broker/client's own private key and certificate |
| **Truststore** | Contains the CA certificates that the broker/client trusts |
| **CA (Certificate Authority)** | Signs certificates to establish trust |
| **Private Key** | Secret key used for encryption; never shared |
| **Certificate** | Public document proving identity, signed by CA |

### One-Way TLS (Server Authentication)

The client verifies the broker's identity. The broker does not verify the client.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Kafka Broker

    Note over C,B: TLS Handshake (One-Way)

    C->>B: ClientHello (supported cipher suites)
    B->>C: ServerHello (chosen cipher suite)
    B->>C: Server Certificate (signed by CA)
    C->>C: Verify certificate against truststore
    Note over C: Is the certificate signed by a trusted CA?
    C->>B: Key Exchange (pre-master secret)
    B->>C: Finished
    C->>B: Finished

    Note over C,B: Encrypted Communication Begins
    C->>B: Encrypted: ProduceRequest
    B->>C: Encrypted: ProduceResponse
```

**Client needs:** Truststore containing the CA certificate
**Broker needs:** Keystore containing its private key and certificate

### Two-Way TLS (Mutual TLS / mTLS)

Both the client and broker verify each other's identity. This provides both encryption **and** authentication.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Kafka Broker

    Note over C,B: TLS Handshake (Mutual / Two-Way)

    C->>B: ClientHello
    B->>C: ServerHello
    B->>C: Server Certificate
    B->>C: CertificateRequest (asks client for its cert)
    C->>C: Verify server certificate
    C->>B: Client Certificate (signed by CA)
    B->>B: Verify client certificate
    Note over B: Client identity = certificate CN or SAN
    C->>B: Key Exchange
    B->>C: Finished
    C->>B: Finished

    Note over C,B: Encrypted + Authenticated Communication
```

**Client needs:** Keystore (its own certificate) + Truststore (CA cert)
**Broker needs:** Keystore (its own certificate) + Truststore (CA cert)

### Broker SSL Configuration

```properties
# Broker SSL configuration
ssl.keystore.location=/var/ssl/kafka.broker.keystore.jks
ssl.keystore.password=keystorepassword
ssl.key.password=keypassword
ssl.truststore.location=/var/ssl/kafka.broker.truststore.jks
ssl.truststore.password=truststorepassword

# Enable SSL listener
listeners=SSL://0.0.0.0:9093
advertised.listeners=SSL://broker1.example.com:9093

# For mTLS: require client certificates
ssl.client.auth=required
# Options: required, requested, none

# TLS version (use TLSv1.3 if possible)
ssl.enabled.protocols=TLSv1.2,TLSv1.3
ssl.protocol=TLSv1.3
```

### Client SSL Configuration

```properties
# Producer/Consumer SSL config
security.protocol=SSL
ssl.truststore.location=/var/ssl/client.truststore.jks
ssl.truststore.password=truststorepassword

# For mTLS only:
ssl.keystore.location=/var/ssl/client.keystore.jks
ssl.keystore.password=keystorepassword
ssl.key.password=keypassword
```

### Certificate Chain of Trust

```mermaid
graph TB
    CA[Root CA Certificate<br/>Self-signed]

    CA -->|signs| IC[Intermediate CA<br/>Optional]
    IC -->|signs| BC[Broker Certificate]
    IC -->|signs| CC[Client Certificate]

    subgraph "Broker Keystore"
        BC
    end

    subgraph "Client Keystore"
        CC
    end

    subgraph "Both Truststores"
        CA2[Root CA Certificate]
    end

    CA -.->|copied to| CA2

    style CA fill:#f44336,color:#fff
    style IC fill:#FF9800,color:#fff
    style BC fill:#4CAF50,color:#fff
    style CC fill:#2196F3,color:#fff
```

---

## Authentication

Authentication verifies the **identity** of clients connecting to Kafka. Kafka supports multiple authentication mechanisms.

### Authentication Methods Comparison

| Method | Security Level | Complexity | Use Case |
|--------|---------------|------------|----------|
| SASL/PLAIN | Low (plaintext passwords) | Low | Development, with TLS in prod |
| SASL/SCRAM | Medium (hashed passwords) | Medium | Production without Kerberos |
| SASL/GSSAPI (Kerberos) | High | High | Enterprise with Kerberos infra |
| SASL/OAUTHBEARER | High | Medium-High | Cloud-native, OAuth2 environments |
| mTLS | High | Medium | Certificate-based environments |

### SASL/PLAIN

The simplest SASL mechanism. Clients send username and password in **cleartext** within the SASL handshake. Must be used with TLS encryption (`SASL_SSL`) to avoid exposing credentials on the wire.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker

    Note over C,B: SASL/PLAIN Authentication
    C->>B: Connect (SASL_SSL)
    Note over C,B: TLS handshake completes first
    C->>B: SASL: username=alice, password=secret123
    B->>B: Check credentials against JAAS config
    alt Credentials valid
        B->>C: Authentication successful
        C->>B: Normal Kafka operations
    else Credentials invalid
        B->>C: Authentication failed
        Note over C: Connection closed
    end
```

**Broker configuration:**

```properties
# server.properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=PLAIN
sasl.mechanism.inter.broker.protocol=PLAIN

# JAAS config (inline or via file)
listener.name.sasl_ssl.plain.sasl.jaas.config=\
  org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="admin" \
  password="admin-secret" \
  user_admin="admin-secret" \
  user_alice="alice-secret" \
  user_bob="bob-secret";
```

**Client configuration:**

```properties
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="alice" \
  password="alice-secret";
```

**Limitation:** Passwords are stored in broker configuration files. No way to add/remove users without restarting the broker.

### SASL/SCRAM (Salted Challenge Response Authentication Mechanism)

SCRAM is more secure than PLAIN because passwords are **never sent over the wire**, even without TLS. Instead, a challenge-response protocol proves the client knows the password.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    participant ZK as ZooKeeper<br/>(credential store)

    Note over C,B: SASL/SCRAM Authentication
    C->>B: ClientFirst (username, nonce)
    B->>ZK: Lookup stored credentials for user
    ZK->>B: Salt, iterations, stored key, server key
    B->>C: ServerFirst (salt, iterations, combined nonce)
    C->>C: Compute: SaltedPassword = Hi(password, salt, iterations)
    C->>C: Compute: ClientProof
    C->>B: ClientFinal (client proof)
    B->>B: Verify client proof against stored key
    B->>C: ServerFinal (server signature)
    C->>C: Verify server signature
    Note over C,B: Mutual authentication complete!
```

**Key advantages over PLAIN:**
- Password never transmitted (even hashed)
- Mutual authentication (client also verifies broker)
- Credentials stored in ZooKeeper (can add/remove users without restart)
- Supports SCRAM-SHA-256 and SCRAM-SHA-512

**Creating SCRAM credentials:**

```bash
# Create user credentials stored in ZooKeeper
kafka-configs.sh --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=alice-secret]' \
  --entity-type users --entity-name alice

kafka-configs.sh --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=bob-secret]' \
  --entity-type users --entity-name bob
```

**Broker configuration:**

```properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=SCRAM-SHA-512
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512

listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=\
  org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="admin" \
  password="admin-secret";
```

**Client configuration:**

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="alice" \
  password="alice-secret";
```

### SASL/GSSAPI (Kerberos)

Kerberos is an industry-standard authentication protocol used in enterprise environments. It provides strong mutual authentication using **tickets** issued by a Key Distribution Center (KDC).

```mermaid
sequenceDiagram
    participant C as Kafka Client
    participant KDC as Kerberos KDC
    participant B as Kafka Broker

    Note over C,KDC: Step 1: Client authenticates to KDC
    C->>KDC: AS-REQ (I am kafka-client@EXAMPLE.COM)
    KDC->>C: AS-REP (TGT - Ticket Granting Ticket)

    Note over C,KDC: Step 2: Client requests service ticket
    C->>KDC: TGS-REQ (I need access to kafka/broker1@EXAMPLE.COM)
    KDC->>C: TGS-REP (Service Ticket for Kafka)

    Note over C,B: Step 3: Client authenticates to Broker
    C->>B: SASL/GSSAPI (present service ticket)
    B->>B: Validate ticket (has broker's keytab)
    B->>C: Authentication successful

    Note over C,B: Encrypted Kafka communication
```

**Key concepts:**
- **Principal:** Identity in Kerberos (e.g., `kafka/broker1.example.com@EXAMPLE.COM`)
- **Keytab:** File containing the principal's encrypted key (replaces password)
- **TGT:** Ticket Granting Ticket -- proves identity to the KDC
- **Service Ticket:** Ticket for accessing a specific service

**Broker configuration:**

```properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=GSSAPI
sasl.kerberos.service.name=kafka

listener.name.sasl_ssl.gssapi.sasl.jaas.config=\
  com.sun.security.auth.module.Krb5LoginModule required \
  useKeyTab=true \
  storeKey=true \
  keyTab="/etc/security/keytabs/kafka_broker.keytab" \
  principal="kafka/broker1.example.com@EXAMPLE.COM";
```

**When to use Kerberos:**
- Organization already has Kerberos infrastructure (Active Directory)
- Need centralized identity management
- Compliance requirements mandate Kerberos
- Hadoop ecosystem integration (uses Kerberos extensively)

### SASL/OAUTHBEARER

OAuth 2.0 based authentication. Clients obtain a JWT token from an OAuth provider and present it to the broker.

```mermaid
sequenceDiagram
    participant C as Kafka Client
    participant IDP as OAuth2 Provider<br/>(Keycloak, Okta, etc.)
    participant B as Kafka Broker

    C->>IDP: Token Request (client_id, client_secret)
    IDP->>C: JWT Access Token

    C->>B: SASL/OAUTHBEARER (JWT token)
    B->>B: Validate JWT signature
    B->>B: Check expiry, audience, scope
    alt Token valid
        B->>C: Authentication successful
    else Token invalid/expired
        B->>C: Authentication failed
        C->>IDP: Refresh token
        IDP->>C: New JWT
        C->>B: Retry with new token
    end
```

**Broker configuration (with custom callback handler):**

```properties
listeners=SASL_SSL://0.0.0.0:9094
sasl.enabled.mechanisms=OAUTHBEARER

listener.name.sasl_ssl.oauthbearer.sasl.jaas.config=\
  org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;

# Custom login callback handler for token validation
listener.name.sasl_ssl.oauthbearer.sasl.server.callback.handler.class=\
  com.example.OAuthBearerValidatorCallbackHandler
```

**When to use OAUTHBEARER:**
- Cloud-native environments
- Microservices with existing OAuth2 infrastructure
- Need fine-grained, token-based access control
- Want centralized identity management without Kerberos

### mTLS Authentication

When using mutual TLS, the client's certificate identity (the **Distinguished Name** or **Subject Alternative Name**) becomes the authenticated principal.

```properties
# Broker configuration for mTLS authentication
listeners=SSL://0.0.0.0:9093
ssl.client.auth=required

# Map certificate DN to a Kafka principal
ssl.principal.mapping.rules=\
  RULE:^CN=([a-zA-Z0-9._-]+),.*$/$1/,\
  DEFAULT
```

For example, a client with certificate `CN=alice,OU=Engineering,O=MyCompany` would be authenticated as principal `alice`.

---

## Authorization (ACLs)

After authentication establishes **who** the client is, authorization determines **what** the client can do.

### ACL Concepts

An ACL (Access Control List) entry has five components:

| Component | Description | Examples |
|-----------|-------------|----------|
| **Principal** | The authenticated identity | `User:alice`, `User:bob` |
| **Permission** | Allow or Deny | `Allow`, `Deny` |
| **Operation** | The action being performed | `Read`, `Write`, `Create`, `Delete`, `Describe`, `Alter`, `All` |
| **Resource** | What the operation applies to | `Topic:orders`, `Group:my-group`, `Cluster:kafka-cluster` |
| **Host** | Client IP filter | `*` (any), `192.168.1.0/24` |

### ACL Decision Flow

```mermaid
flowchart TD
    REQ[Client Request] --> AUTH{Is client<br/>authenticated?}
    AUTH -->|No| DENY1[DENY: Not authenticated]
    AUTH -->|Yes| SUPER{Is client a<br/>super.user?}
    SUPER -->|Yes| ALLOW1[ALLOW: Super user]
    SUPER -->|No| ACL{Any matching<br/>DENY ACL?}
    ACL -->|Yes| DENY2[DENY: Explicit deny]
    ACL -->|No| ACL2{Any matching<br/>ALLOW ACL?}
    ACL2 -->|Yes| ALLOW2[ALLOW: ACL match]
    ACL2 -->|No| DEFAULT{allow.everyone<br/>.if.no.acl.found?}
    DEFAULT -->|true| ALLOW3[ALLOW: Default allow]
    DEFAULT -->|false| DENY3[DENY: No matching ACL]

    style ALLOW1 fill:#4CAF50,color:#fff
    style ALLOW2 fill:#4CAF50,color:#fff
    style ALLOW3 fill:#4CAF50,color:#fff
    style DENY1 fill:#f44336,color:#fff
    style DENY2 fill:#f44336,color:#fff
    style DENY3 fill:#f44336,color:#fff
```

### Resource Types and Operations

| Resource | Valid Operations |
|----------|-----------------|
| `Topic` | Read, Write, Create, Delete, Describe, DescribeConfigs, AlterConfigs, All |
| `Group` | Read, Delete, Describe, All |
| `Cluster` | Create, ClusterAction, DescribeConfigs, AlterConfigs, IdempotentWrite, Alter, Describe, All |
| `TransactionalId` | Describe, Write, All |
| `DelegationToken` | Describe, All |

### Using kafka-acls.sh

The `kafka-acls.sh` tool manages ACLs from the command line.

#### Grant Produce Access

```bash
# Allow alice to produce to the 'orders' topic
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:alice \
  --operation Write \
  --operation Describe \
  --topic orders
```

#### Grant Consume Access

```bash
# Allow bob to consume from 'orders' topic using consumer group 'order-consumers'
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:bob \
  --operation Read \
  --operation Describe \
  --topic orders

kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:bob \
  --operation Read \
  --group order-consumers
```

#### Wildcard ACLs

```bash
# Allow the 'analytics' user to read from ALL topics
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:analytics \
  --operation Read \
  --operation Describe \
  --topic '*'

# Allow the 'analytics' user to use any consumer group starting with 'analytics-'
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:analytics \
  --operation Read \
  --group --resource-pattern-type prefixed analytics-
```

#### Prefixed ACLs (Pattern-Based)

```bash
# Allow team-orders to produce to any topic starting with 'orders.'
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:team-orders \
  --operation Write \
  --topic --resource-pattern-type prefixed orders.
```

#### List ACLs

```bash
# List all ACLs
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --list

# List ACLs for a specific topic
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --list --topic orders

# List ACLs for a specific principal
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --list --principal User:alice
```

#### Remove ACLs

```bash
# Remove alice's write access to 'orders'
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --remove \
  --allow-principal User:alice \
  --operation Write \
  --topic orders
```

### Broker Authorization Configuration

```properties
# Enable ACL authorizer
authorizer.class.name=kafka.security.authorizer.AclAuthorizer

# Super users bypass all ACL checks
super.users=User:admin;User:kafka-broker

# Default behavior when no ACL matches
# false = deny (recommended for production)
# true = allow (useful during migration)
allow.everyone.if.no.acl.found=false
```

### Common ACL Patterns

```mermaid
graph TB
    subgraph "Producer ACLs"
        P[Producer: alice]
        P -->|Write + Describe| T1[Topic: orders]
        P -->|Write + Describe| TID[TransactionalId: alice-tx]
        P -->|IdempotentWrite| CL[Cluster]
    end

    subgraph "Consumer ACLs"
        C[Consumer: bob]
        C -->|Read + Describe| T2[Topic: orders]
        C -->|Read| G[Group: order-group]
    end

    subgraph "Streams ACLs"
        S[Streams App: processor]
        S -->|Read| T3[Input Topics]
        S -->|Write| T4[Output Topics]
        S -->|All| T5[Internal Topics<br/>prefix: app-]
        S -->|Read| G2[Group: app-id]
    end

    style P fill:#4CAF50,color:#fff
    style C fill:#2196F3,color:#fff
    style S fill:#FF9800,color:#fff
```

### RBAC (Role-Based Access Control) -- Confluent Platform

Confluent Platform extends Kafka's ACL model with **RBAC**, which provides:

- **Predefined roles:** SystemAdmin, ClusterAdmin, Operator, DeveloperRead, DeveloperWrite, DeveloperManage, ResourceOwner
- **Role bindings:** Assign roles to principals for specific resources or scopes
- **Centralized management:** Via Confluent Control Center or REST API
- **Hierarchical scopes:** Cluster > Environment > Topic/Group

```mermaid
graph TB
    subgraph "RBAC Model"
        U[User: alice] -->|role binding| R[Role: DeveloperWrite]
        R -->|scope| S[Cluster: production<br/>Topic: orders-*]
    end

    subgraph "Predefined Roles"
        R1[SystemAdmin<br/>Full access]
        R2[ClusterAdmin<br/>Cluster management]
        R3[Operator<br/>Operational tasks]
        R4[DeveloperWrite<br/>Produce to topics]
        R5[DeveloperRead<br/>Consume from topics]
        R6[DeveloperManage<br/>Create/delete topics]
        R7[ResourceOwner<br/>Full access to owned resources]
    end

    style U fill:#2196F3,color:#fff
    style R fill:#FF9800,color:#fff
```

---

## Encryption at Rest

Kafka does not natively provide encryption at rest. Messages stored on broker disks are in plaintext. Options for encrypting data at rest:

### Approach 1: Filesystem/Volume Encryption

Use operating system or cloud provider features:
- **Linux:** LUKS (Linux Unified Key Setup) for disk encryption
- **AWS:** EBS encryption, S3 server-side encryption for tiered storage
- **GCP:** Persistent disk encryption (default)
- **Azure:** Azure Disk Encryption

This is transparent to Kafka and recommended for production.

### Approach 2: Application-Level Encryption

Encrypt messages before producing them, decrypt after consuming:

```
Producer -> Encrypt(message) -> Kafka (stores encrypted bytes) -> Decrypt(message) -> Consumer
```

**Advantages:**
- True end-to-end encryption
- Kafka brokers never see plaintext data
- Fine-grained control per topic or field

**Disadvantages:**
- Cannot use Schema Registry effectively (schema is encrypted)
- Cannot use Kafka Streams processing on encrypted data
- SMTs in Connect cannot transform encrypted fields
- Key management complexity

### Approach 3: Confluent Field-Level Encryption

Confluent provides field-level encryption that integrates with Schema Registry:
- Individual fields in Avro/Protobuf schemas can be marked as encrypted
- Encryption/decryption is handled by the serializer/deserializer
- Non-encrypted fields remain readable for processing

---

## Security Best Practices

### Network Security

1. **Use `SASL_SSL` for all client-facing listeners** -- never expose `PLAINTEXT` or `SASL_PLAINTEXT` in production
2. **Separate internal and external listeners** -- use different ports and security settings
3. **Firewall rules** -- restrict broker ports to known client IPs/subnets
4. **Private networks** -- place Kafka brokers in a private VPC/subnet

### Authentication

5. **Use SCRAM over PLAIN** -- SCRAM credentials are stored in ZooKeeper and can be managed dynamically
6. **Rotate credentials regularly** -- especially for SASL/PLAIN and SCRAM passwords
7. **Use short-lived tokens for OAUTHBEARER** -- set appropriate expiry times
8. **Use service accounts** -- one per application, not shared credentials
9. **Protect keytabs and keystores** -- restrict file permissions to the Kafka user

### Authorization

10. **Deny by default** -- set `allow.everyone.if.no.acl.found=false`
11. **Use prefixed ACLs** -- avoid wildcard `*` ACLs where possible
12. **Principle of least privilege** -- grant only the minimum required operations
13. **Separate admin and application users** -- admin operations should use dedicated principals
14. **Audit ACL changes** -- log all ACL modifications

### Certificate Management

15. **Use a proper CA** -- do not use self-signed certificates in production
16. **Set certificate expiry** -- typically 1-2 years, with automated rotation
17. **Use SAN (Subject Alternative Names)** -- include all broker hostnames and IPs
18. **Monitor certificate expiry** -- alert well before certificates expire
19. **Store passwords securely** -- use vault solutions for keystore/truststore passwords

### Operational Security

20. **Encrypt ZooKeeper communication** -- use SASL + TLS for ZooKeeper connections
21. **Secure the Connect REST API** -- use authentication and TLS
22. **Limit JMX access** -- JMX can be used to extract sensitive configuration
23. **Log security events** -- enable audit logging for authentication and authorization events

---

## Multi-Tenancy Security

When multiple teams share a Kafka cluster, security isolation becomes critical.

### Multi-Tenancy Architecture

```mermaid
graph TB
    subgraph "Shared Kafka Cluster"
        subgraph "Team A (Orders)"
            TA_P[Producer: team-a-producer]
            TA_C[Consumer: team-a-consumer]
            TA_T1[Topic: team-a.orders]
            TA_T2[Topic: team-a.payments]
        end

        subgraph "Team B (Users)"
            TB_P[Producer: team-b-producer]
            TB_C[Consumer: team-b-consumer]
            TB_T1[Topic: team-b.users]
            TB_T2[Topic: team-b.profiles]
        end

        subgraph "Shared"
            ADMIN[Admin: kafka-admin]
        end
    end

    TA_P -->|Write| TA_T1
    TA_P -->|Write| TA_T2
    TA_C -->|Read| TA_T1
    TA_C -->|Read| TA_T2

    TB_P -->|Write| TB_T1
    TB_P -->|Write| TB_T2
    TB_C -->|Read| TB_T1
    TB_C -->|Read| TB_T2

    TA_P -.->|DENIED| TB_T1
    TB_P -.->|DENIED| TA_T1

    style TA_P fill:#4CAF50,color:#fff
    style TB_P fill:#2196F3,color:#fff
    style ADMIN fill:#f44336,color:#fff
```

### Multi-Tenancy Best Practices

1. **Topic naming convention:** Use prefixes (e.g., `team-a.orders`, `team-b.users`)
2. **Prefixed ACLs:** Grant each team access only to their prefixed topics and consumer groups
3. **Quotas:** Set produce and consume rate quotas per user/client to prevent noisy neighbors
4. **Separate credentials:** Each team gets unique service accounts
5. **Admin isolation:** Only designated admins can create/delete topics and manage ACLs

```bash
# Set up Team A ACLs using prefixed resources
kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:team-a-producer \
  --operation Write --operation Describe \
  --topic --resource-pattern-type prefixed team-a.

kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:team-a-consumer \
  --operation Read --operation Describe \
  --topic --resource-pattern-type prefixed team-a.

kafka-acls.sh --bootstrap-server localhost:9092 \
  --command-config admin.properties \
  --add \
  --allow-principal User:team-a-consumer \
  --operation Read \
  --group --resource-pattern-type prefixed team-a-

# Set quotas to prevent noisy neighbors
kafka-configs.sh --bootstrap-server localhost:9092 \
  --alter --add-config 'producer_byte_rate=10485760,consumer_byte_rate=20971520' \
  --entity-type users --entity-name team-a-producer
```

---

## Audit Logging

Audit logging tracks **who** did **what** and **when** in your Kafka cluster.

### What to Audit

| Event | Importance | Example |
|-------|-----------|---------|
| Authentication success/failure | High | User `alice` authenticated via SCRAM |
| Authorization success/failure | High | User `bob` denied Read on `secret-topic` |
| Topic creation/deletion | High | User `admin` created topic `orders` |
| ACL changes | Critical | User `admin` granted Write to `User:eve` |
| Configuration changes | High | User `admin` changed retention.ms |
| Consumer group changes | Medium | Group `my-group` rebalanced |

### Enabling Audit Logging

**Apache Kafka (basic):**

```properties
# Enable authorization logging
log4j.logger.kafka.authorizer.logger=INFO, authorizerAppender
log4j.additivity.kafka.authorizer.logger=false

log4j.appender.authorizerAppender=org.apache.log4j.RollingFileAppender
log4j.appender.authorizerAppender.File=/var/log/kafka/kafka-authorizer.log
log4j.appender.authorizerAppender.layout=org.apache.log4j.PatternLayout
log4j.appender.authorizerAppender.layout.ConversionPattern=[%d] %p %m (%c)%n
```

**Confluent Platform:**

Confluent provides a dedicated Audit Log feature that writes audit events to Kafka topics, making them queryable and integrable with SIEM systems.

### Audit Log Integration

```mermaid
graph LR
    subgraph "Kafka Cluster"
        AUTH_EVENTS[Authentication Events]
        AUTHZ_EVENTS[Authorization Events]
        ADMIN_EVENTS[Admin Events]
    end

    subgraph "Audit Pipeline"
        AT[Audit Log Topic<br/>confluent-audit-log]
        AUTH_EVENTS --> AT
        AUTHZ_EVENTS --> AT
        ADMIN_EVENTS --> AT
    end

    subgraph "Analysis"
        SIEM[SIEM System<br/>Splunk / ELK]
        ALERT[Alert System]
        ARCHIVE[(Long-term Storage)]
    end

    AT --> SIEM
    AT --> ALERT
    AT --> ARCHIVE

    style AT fill:#FF9800,color:#fff
    style SIEM fill:#2196F3,color:#fff
```

---

## Summary

Kafka security requires a layered approach:

1. **Encryption (TLS):** Protects data in transit between clients and brokers
2. **Authentication (SASL/mTLS):** Verifies the identity of every client
3. **Authorization (ACLs):** Controls what each authenticated principal can do
4. **Encryption at rest:** Protects stored data via filesystem or application-level encryption
5. **Audit logging:** Provides accountability and compliance evidence

Always use `SASL_SSL` in production, apply the principle of least privilege with ACLs, and monitor security events through audit logging.
