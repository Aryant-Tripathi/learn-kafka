# Module 10 - Kafka Security: Questions

## Conceptual Questions

### Question 1: Security Protocols
**Explain the four Kafka listener security protocols (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`). When would you use each one?**

<details>
<summary>Answer</summary>

| Protocol | Encryption | Authentication | Use Case |
|----------|-----------|----------------|----------|
| `PLAINTEXT` | No | No | Development only, never in production |
| `SSL` | Yes (TLS) | Optional (mTLS) | When you need encryption and/or certificate-based auth |
| `SASL_PLAINTEXT` | No | Yes (SASL) | Testing SASL without TLS overhead (never in prod) |
| `SASL_SSL` | Yes (TLS) | Yes (SASL) | **Production standard** -- encryption + SASL authentication |

**Recommended:** Always use `SASL_SSL` for client-facing listeners in production. You might use `PLAINTEXT` for inter-broker communication only if the brokers are on a fully trusted, isolated network (though `SASL_SSL` is still preferred).

A common pattern is to expose multiple listeners:
- `PLAINTEXT` on an internal port for legacy clients during migration
- `SASL_SSL` on an external port for all new clients
- A separate `SASL_SSL` listener for inter-broker communication
</details>

---

### Question 2: Keystores and Truststores
**What is the difference between a keystore and a truststore? Which components need which, and why?**

<details>
<summary>Answer</summary>

**Keystore:** Contains the entity's **own private key and certificate**. It proves "this is who I am" to the other party. The private key is secret and never shared.

**Truststore:** Contains the **CA certificates** that the entity trusts. It answers "do I trust the certificate presented by the other party?"

| Component | Keystore | Truststore | Reason |
|-----------|----------|------------|--------|
| Broker | Always | Always | Must prove its identity to clients; must verify client certs (mTLS) or inter-broker certs |
| Client (one-way TLS) | Not needed | Yes | Must verify the broker's certificate |
| Client (mTLS) | Yes | Yes | Must prove identity to broker AND verify broker's cert |

The trust chain works as follows:
1. Entity A presents its certificate (from its keystore)
2. Entity B checks if A's certificate was signed by a CA that exists in B's truststore
3. If the CA is trusted, the connection proceeds
</details>

---

### Question 3: SASL/SCRAM vs SASL/PLAIN
**Compare SASL/SCRAM with SASL/PLAIN. Why is SCRAM considered more secure?**

<details>
<summary>Answer</summary>

**SASL/PLAIN:**
- Sends username and password in **cleartext** during the SASL handshake
- Without TLS, credentials are visible on the wire
- Even with TLS, the broker receives the plaintext password
- Credentials stored in broker config files (static, requires restart to change)
- No mutual authentication (broker doesn't prove its identity to the client via SASL)

**SASL/SCRAM:**
- Password is **never sent over the wire** (uses challenge-response)
- Uses salted, iterated hashing (PBKDF2)
- Provides **mutual authentication** (both client and broker prove knowledge of the password)
- Credentials stored in ZooKeeper (dynamic, can add/remove users without restart)
- Resistant to replay attacks (uses nonces)
- Available in two strengths: SCRAM-SHA-256 and SCRAM-SHA-512

**Why SCRAM is more secure:**
1. Even if TLS is compromised, the password is not exposed (defense in depth)
2. The broker never sees the plaintext password -- it only has the stored key
3. Dynamic credential management reduces operational risk
4. Mutual authentication prevents man-in-the-middle attacks at the SASL layer
</details>

---

### Question 4: ACL Evaluation
**Describe the exact order in which Kafka evaluates ACLs when a client makes a request. What happens if no ACL matches?**

<details>
<summary>Answer</summary>

Kafka evaluates ACLs in this order:

1. **Is the client authenticated?** If not, the request is denied.

2. **Is the client a super user?** (`super.users` config). If yes, the request is **allowed** immediately -- no ACL check needed.

3. **Are there any DENY ACLs that match?** Kafka checks for ACL entries where:
   - Principal matches the client (or wildcard `User:*`)
   - Permission is `Deny`
   - Operation matches the request
   - Resource matches (exact, prefixed, or wildcard)
   - Host matches
   If a DENY match is found, the request is **denied**.

4. **Are there any ALLOW ACLs that match?** Same matching logic but for `Allow` permission. If found, the request is **allowed**.

5. **No ACL matches:** Kafka checks `allow.everyone.if.no.acl.found`:
   - `true`: Request is **allowed** (dangerous in production)
   - `false` (recommended): Request is **denied**

**Important nuance:** DENY takes precedence over ALLOW. If both a DENY and ALLOW ACL match, the request is denied. This allows patterns like "allow everyone except user X."
</details>

---

### Question 5: mTLS Authentication
**Explain how mutual TLS (mTLS) provides authentication in Kafka. How does Kafka extract the principal from a client certificate?**

<details>
<summary>Answer</summary>

**mTLS Authentication Flow:**
1. The TLS handshake includes the broker requesting a client certificate (`ssl.client.auth=required`)
2. The client sends its certificate (from its keystore)
3. The broker verifies the client certificate against its truststore (checks CA signature, expiry, revocation)
4. If valid, the client's identity is extracted from the certificate

**Principal extraction:**
By default, the principal is the full **Distinguished Name (DN)** from the certificate, e.g., `CN=alice,OU=Engineering,O=MyCompany`.

You can customize this with `ssl.principal.mapping.rules`:

```properties
ssl.principal.mapping.rules=\
  RULE:^CN=([a-zA-Z0-9._-]+),.*$/$1/,\
  DEFAULT
```

This regex extracts just the CN value, so `CN=alice,OU=Engineering,O=MyCompany` becomes principal `alice`.

**Advantages of mTLS auth:**
- No passwords to manage -- identity is cryptographic
- Automatic mutual authentication
- Can be combined with SASL for defense in depth
- Certificate rotation provides natural credential rotation

**Disadvantages:**
- Certificate management at scale is complex
- Revoking a certificate is harder than disabling a password
- Every client needs a unique certificate
</details>

---

### Question 6: Kerberos in Kafka
**Why would an organization choose Kerberos (SASL/GSSAPI) for Kafka authentication? What are the operational challenges?**

<details>
<summary>Answer</summary>

**Reasons to choose Kerberos:**
- Organization already has Kerberos infrastructure (Active Directory, MIT KDC)
- Centralized identity management across all services
- Strong, well-audited security protocol
- Hadoop ecosystem compatibility (HDFS, HBase, Hive all use Kerberos)
- Compliance requirements mandate it
- Ticket-based: no passwords transmitted, tickets expire automatically
- Single Sign-On (SSO) capability

**Operational challenges:**
1. **Complex setup:** Requires a KDC, realm configuration, DNS setup, and keytab distribution
2. **Time synchronization:** Kerberos requires clocks to be within 5 minutes; need NTP across all machines
3. **Keytab management:** Distributing and rotating keytab files securely at scale
4. **DNS dependency:** Kerberos relies heavily on proper forward and reverse DNS
5. **Debugging:** Kerberos errors are notoriously cryptic
6. **Container challenges:** Running Kerberos in Docker/Kubernetes requires extra configuration for hostname resolution
7. **Cross-realm trust:** If clients and servers are in different Kerberos realms, trust relationships must be configured
8. **Ticket expiry:** Long-running applications need to handle ticket renewal
</details>

---

### Question 7: Encryption at Rest
**Kafka does not natively support encryption at rest. What are the three approaches to encrypting data stored on Kafka broker disks, and what are the trade-offs of each?**

<details>
<summary>Answer</summary>

**Approach 1: Filesystem/Volume Encryption**
- Use OS-level encryption (LUKS, dm-crypt) or cloud provider features (EBS encryption, GCP default encryption)
- **Pros:** Transparent to Kafka, no application changes, protects all data uniformly
- **Cons:** Kafka process can still read plaintext (protects against disk theft, not compromised broker process)

**Approach 2: Application-Level Encryption**
- Producers encrypt messages before sending; consumers decrypt after receiving
- **Pros:** True end-to-end encryption, brokers never see plaintext, fine-grained per-topic/per-field control
- **Cons:** Cannot use Kafka Streams or ksqlDB on encrypted data, Schema Registry cannot validate encrypted fields, Connect SMTs cannot transform encrypted data, key management overhead

**Approach 3: Confluent Field-Level Encryption**
- Schema Registry-aware encryption of specific fields
- **Pros:** Selective encryption (encrypt PII, leave other fields readable), compatible with Kafka ecosystem tools for non-encrypted fields
- **Cons:** Confluent Platform only (not open source), still requires key management, encrypted fields cannot be processed by streams

**Recommendation:** Use filesystem encryption (Approach 1) as the baseline for all deployments. Add application-level encryption (Approach 2 or 3) for highly sensitive data that must be protected even from Kafka administrators.
</details>

---

### Question 8: Security Migration
**Your team has a production Kafka cluster running without any security. Describe a safe migration plan to enable SASL_SSL with ACLs without causing downtime.**

<details>
<summary>Answer</summary>

**Phase 1: Add SSL (non-breaking)**
1. Generate certificates for all brokers
2. Add an SSL listener on a new port alongside the existing PLAINTEXT listener
3. Rolling restart brokers (one at a time)
4. Verify SSL endpoint works with test clients

**Phase 2: Enable SASL on the SSL listener**
1. Configure SASL on the new SSL listener (creating a SASL_SSL listener)
2. Create SCRAM credentials for all application users and the inter-broker user
3. Rolling restart brokers
4. Test SASL_SSL connections

**Phase 3: Migrate clients (gradual)**
1. Update client applications one by one to use SASL_SSL
2. Each application gets its own credentials
3. Monitor for authentication failures
4. Keep PLAINTEXT listener active during migration

**Phase 4: Enable ACLs (permissive first)**
1. Set `authorizer.class.name=kafka.security.authorizer.AclAuthorizer`
2. Set `allow.everyone.if.no.acl.found=true` (permissive mode)
3. Rolling restart brokers
4. Create ACLs for all known applications
5. Monitor authorizer logs to find any missing ACLs

**Phase 5: Enforce ACLs**
1. Set `allow.everyone.if.no.acl.found=false`
2. Rolling restart brokers
3. Monitor for authorization failures and add missing ACLs

**Phase 6: Remove PLAINTEXT listener**
1. Verify no clients are using the PLAINTEXT listener (check connection metrics)
2. Remove the PLAINTEXT listener from broker configuration
3. Rolling restart brokers

Each phase is independently reversible. Never do multiple phases in a single change.
</details>

---

## Hands-On Questions

### Question 9: Generate Certificates
**Generate a CA, a broker keystore, and a client keystore using `keytool` and `openssl`. Verify the certificates are correctly signed by listing the keystore contents.**

<details>
<summary>Answer</summary>

```bash
# See the full script in IMPLEMENTATION.md
# Quick verification:

# Generate all certs
./generate-certs.sh

# Verify broker keystore has both CA and broker certs
keytool -list -v -keystore certs/kafka.broker.keystore.jks \
  -storepass kafka-security-password | grep -E "Alias|Owner|Issuer"

# Expected output:
# Alias name: ca-root
# Owner: CN=Kafka-Security-CA,...
# Issuer: CN=Kafka-Security-CA,...  (self-signed)
#
# Alias name: broker
# Owner: CN=kafka-broker,...
# Issuer: CN=Kafka-Security-CA,...  (signed by our CA)

# Verify the certificate chain
keytool -list -v -keystore certs/kafka.broker.keystore.jks \
  -alias broker \
  -storepass kafka-security-password | grep "Certificate chain length"
# Should be: Certificate chain length: 2
```
</details>

---

### Question 10: Configure SSL Broker
**Start a Kafka broker with SSL enabled using Docker Compose. Verify that you can produce and consume messages over the SSL listener, but NOT over an unauthenticated connection.**

<details>
<summary>Answer</summary>

```bash
# Start the SSL cluster
docker compose -f docker-compose-ssl.yml up -d

# Wait for broker to be ready
sleep 15

# Produce over SSL (should work)
docker exec kafka-ssl kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic ssl-test \
  --producer.config /etc/kafka/secrets/client-ssl.properties \
  <<< "Secure message"

# Consume over SSL (should work)
docker exec kafka-ssl kafka-console-consumer \
  --bootstrap-server localhost:9093 \
  --topic ssl-test \
  --from-beginning \
  --consumer.config /etc/kafka/secrets/client-ssl.properties \
  --max-messages 1

# Try to connect without SSL config (should fail)
docker exec kafka-ssl kafka-console-producer \
  --bootstrap-server localhost:9093 \
  --topic ssl-test \
  <<< "This should fail"
# Expected: SSL handshake failure or connection refused
```
</details>

---

### Question 11: SCRAM User Management
**Create three SCRAM-SHA-512 users (admin, producer-app, consumer-app). Then delete the producer-app user and verify it can no longer authenticate.**

<details>
<summary>Answer</summary>

```bash
# Create users
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=admin-pass]' \
  --entity-type users --entity-name admin

docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=producer-pass]' \
  --entity-type users --entity-name producer-app

docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=consumer-pass]' \
  --entity-type users --entity-name consumer-app

# List all users
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --describe --entity-type users

# Delete producer-app credentials
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter --delete-config 'SCRAM-SHA-512' \
  --entity-type users --entity-name producer-app

# Verify producer-app can no longer authenticate
# Create a properties file for producer-app and try to list topics
cat > /tmp/producer-app.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="producer-app" \
  password="producer-pass";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

docker cp /tmp/producer-app.properties kafka-scram:/tmp/producer-app.properties

docker exec kafka-scram kafka-topics \
  --bootstrap-server localhost:9094 \
  --command-config /tmp/producer-app.properties \
  --list
# Expected: Authentication failed
```
</details>

---

### Question 12: ACL Enforcement
**Set up ACLs so that user `analytics` can read from any topic with prefix `events.` but cannot produce to any topic. Verify with both allowed and denied operations.**

<details>
<summary>Answer</summary>

```bash
# Create the analytics user
docker exec kafka-scram kafka-configs \
  --bootstrap-server localhost:9092 \
  --alter --add-config 'SCRAM-SHA-512=[password=analytics-pass]' \
  --entity-type users --entity-name analytics

# Create prefixed ACLs for reading
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:analytics \
  --operation Read \
  --operation Describe \
  --topic --resource-pattern-type prefixed events.

# Allow analytics to use consumer groups with prefix 'analytics-'
docker exec kafka-scram kafka-acls \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --add \
  --allow-principal User:analytics \
  --operation Read \
  --group --resource-pattern-type prefixed analytics-

# Create test topics
docker exec kafka-scram kafka-topics \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --create --topic events.clicks --partitions 1 --replication-factor 1

docker exec kafka-scram kafka-topics \
  --bootstrap-server localhost:9094 \
  --command-config /etc/kafka/secrets/admin-scram.properties \
  --create --topic orders --partitions 1 --replication-factor 1

# Produce test data as admin
docker exec kafka-scram bash -c 'echo "click event" | kafka-console-producer \
  --bootstrap-server localhost:9094 \
  --topic events.clicks \
  --producer.config /etc/kafka/secrets/admin-scram.properties'

# Create analytics properties file
cat > certs/analytics-scram.properties << 'EOF'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="analytics" \
  password="analytics-pass";
ssl.truststore.location=/etc/kafka/secrets/kafka.client.truststore.jks
ssl.truststore.password=kafka-security-password
EOF

# Test: analytics reads from events.clicks (should SUCCEED)
docker exec kafka-scram kafka-console-consumer \
  --bootstrap-server localhost:9094 \
  --topic events.clicks \
  --from-beginning \
  --group analytics-clicks \
  --consumer.config /etc/kafka/secrets/analytics-scram.properties \
  --max-messages 1

# Test: analytics writes to events.clicks (should FAIL)
docker exec kafka-scram bash -c 'echo "unauthorized" | kafka-console-producer \
  --bootstrap-server localhost:9094 \
  --topic events.clicks \
  --producer.config /etc/kafka/secrets/analytics-scram.properties'

# Test: analytics reads from orders (should FAIL - wrong prefix)
docker exec kafka-scram kafka-console-consumer \
  --bootstrap-server localhost:9094 \
  --topic orders \
  --from-beginning \
  --group analytics-orders \
  --consumer.config /etc/kafka/secrets/analytics-scram.properties \
  --max-messages 1
```
</details>

---

### Question 13: Spring Boot SSL Integration
**Configure a Spring Boot application to connect to a Kafka broker using SASL_SSL with SCRAM-SHA-512 authentication. Show both the `application.yml` configuration and verify the connection works.**

<details>
<summary>Answer</summary>

```yaml
# application.yml
spring:
  kafka:
    bootstrap-servers: localhost:9094
    security:
      protocol: SASL_SSL
    ssl:
      trust-store-location: file:/path/to/certs/kafka.client.truststore.jks
      trust-store-password: kafka-security-password
      trust-store-type: JKS
    properties:
      sasl.mechanism: SCRAM-SHA-512
      sasl.jaas.config: >
        org.apache.kafka.common.security.scram.ScramLoginModule required
        username="alice"
        password="alice-secret";

    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      group-id: spring-secure-group
      auto-offset-reset: earliest
```

**Verification:**

```java
@SpringBootApplication
public class SecureKafkaApp implements CommandLineRunner {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Override
    public void run(String... args) throws Exception {
        // This will fail fast if security is misconfigured
        kafkaTemplate.send("secure-orders", "key1", "Secure test message")
            .whenComplete((result, ex) -> {
                if (ex != null) {
                    System.err.println("Failed to send: " + ex.getMessage());
                } else {
                    System.out.println("Sent successfully to partition "
                        + result.getRecordMetadata().partition());
                }
            });
    }

    @KafkaListener(topics = "secure-orders")
    public void listen(String message) {
        System.out.println("Received: " + message);
    }
}
```

If security is misconfigured, you will see clear errors:
- Wrong password: `SaslAuthenticationException: Authentication failed`
- Missing truststore: `SSLHandshakeException: unable to find valid certification path`
- No ACL: `TopicAuthorizationException: Not authorized to access topics`
</details>

---

## Challenge Problems

### Challenge 1: Zero-Downtime Security Migration
**You have a production Kafka cluster with 5 brokers and 50 client applications running with `PLAINTEXT` security. Design and implement a zero-downtime migration plan to `SASL_SSL` with SCRAM-SHA-512 authentication and ACLs. Include rollback procedures for each phase.**

<details>
<summary>Hints</summary>

- Use multiple listeners: keep PLAINTEXT active while adding SASL_SSL
- Migrate clients in batches, not all at once
- Use `allow.everyone.if.no.acl.found=true` initially
- Enable authorizer logging to discover which ACLs are needed
- Each phase should be independently reversible
- Monitor connection metrics to track migration progress
- Consider using a canary deployment (migrate one non-critical app first)
- Document a rollback procedure: for each phase, what broker config change reverts it?
</details>

---

### Challenge 2: Multi-Tenant Security Architecture
**Design a complete security architecture for a Kafka cluster shared by three teams (Orders, Payments, Analytics). Each team should be isolated from the others, with the Analytics team having read-only access to all teams' data. Implement the full ACL configuration and show how quotas prevent one team from impacting others.**

<details>
<summary>Hints</summary>

- Define a topic naming convention: `team-name.topic-name`
- Each team gets dedicated SCRAM credentials
- Use prefixed ACLs for team isolation
- Analytics team gets read-only prefixed ACLs for all team prefixes
- Set producer and consumer byte rate quotas per user
- Consider request rate quotas as well
- Create a separate admin user per team for topic management within their namespace
- Show the complete `kafka-acls.sh` commands for all teams
- Test cross-team access is denied
</details>

---

### Challenge 3: Certificate Automation
**Build a certificate rotation system for a Kafka cluster. The system should: (a) detect certificates nearing expiry, (b) generate new certificates signed by the same CA, (c) update keystores and truststores, and (d) trigger rolling restarts of affected brokers. Discuss how to handle client certificate rotation without downtime.**

<details>
<summary>Hints</summary>

- Use `keytool -list -v` to check certificate expiry dates
- Write a script that checks all keystores and alerts at 30, 14, and 7 days before expiry
- New certificates can coexist with old ones in a keystore (different aliases)
- Brokers can be updated with rolling restarts (one at a time)
- Clients: add the new certificate to the keystore alongside the old one, then remove the old one after all brokers have been updated
- Consider using short-lived certificates (e.g., 90 days) with automated rotation
- The CA certificate typically has a much longer validity (5-10 years)
- If using Kubernetes, look at cert-manager for automated certificate lifecycle
</details>
