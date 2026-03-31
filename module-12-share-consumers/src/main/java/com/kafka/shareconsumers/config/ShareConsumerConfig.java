package com.kafka.shareconsumers.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * =============================================================================
 * ShareConsumerConfig - Configuration for Kafka Share Consumers
 * =============================================================================
 *
 * WHY WE NEED THIS:
 * ==================
 * Spring Kafka (as of 3.x) does not have native support for share consumers.
 * There is no @ShareKafkaListener annotation or ShareConsumerFactory.
 *
 * Share consumers use a completely different Java class:
 *   - Traditional: org.apache.kafka.clients.consumer.KafkaConsumer
 *   - Share:       org.apache.kafka.clients.consumer.KafkaShareConsumer
 *
 * Therefore, we must configure the KafkaShareConsumer manually using raw
 * Kafka client Properties, and manage the consumer lifecycle ourselves
 * (create, subscribe, poll loop, close) in our Spring components.
 *
 * WHAT THIS CLASS DOES:
 * =====================
 *   1. Provides a Properties bean with all settings needed to create a
 *      KafkaShareConsumer (bootstrap servers, group.id, group.type=share,
 *      deserializers, etc.)
 *   2. Creates the Kafka topic via KafkaAdmin (auto-creates if not exists)
 *   3. Logs the configuration at startup for debugging
 *
 * KEY PROPERTY: group.type=share
 * ===============================
 * This single property is what makes the consumer a SHARE consumer instead
 * of a traditional consumer. When group.type=share:
 *   - The consumer joins a share group (not a consumer group)
 *   - Multiple consumers can read from the same partition
 *   - Records are acknowledged individually (not via offset commits)
 *   - The broker distributes records among consumers
 */
@Configuration
public class ShareConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(ShareConsumerConfig.class);

    // =========================================================================
    // Injected properties from application.yml
    // =========================================================================

    /**
     * Kafka bootstrap servers (e.g., "localhost:9092").
     * Injected from spring.kafka.bootstrap-servers in application.yml.
     */
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    /**
     * The share group ID. All consumers with this ID form a share group.
     * Injected from app.kafka.share-group.group-id in application.yml.
     */
    @Value("${app.kafka.share-group.group-id}")
    private String shareGroupId;

    /**
     * The topic name for task distribution.
     * Injected from app.kafka.topics.tasks in application.yml.
     */
    @Value("${app.kafka.topics.tasks}")
    private String tasksTopic;

    // =========================================================================
    // KafkaAdmin Bean - for topic auto-creation
    // =========================================================================

    /**
     * KafkaAdmin is a Spring Kafka utility that manages Kafka admin operations.
     * When the application starts, it checks if the configured topics exist
     * and creates them if they don't.
     *
     * This uses the standard AdminClient -- admin operations are not affected
     * by share groups.
     */
    @Bean
    public KafkaAdmin kafkaAdmin() {
        // AdminClient configuration -- only needs bootstrap servers
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return new KafkaAdmin(configs);
    }

    /**
     * Defines the topic for task distribution.
     *
     * We use 3 partitions. In a traditional consumer group, this would limit
     * us to 3 consumers. But with share groups, the number of partitions
     * does NOT limit the number of consumers -- we can have 3, 10, or 100
     * consumers all reading from these 3 partitions.
     *
     * The partition count still matters for:
     *   - Parallelism on the BROKER side (each partition is handled by one thread)
     *   - Data distribution (records are spread across partitions by key hash)
     *   - Replication factor (each partition is replicated independently)
     *
     * But it does NOT limit consumer-side parallelism in share groups.
     */
    @Bean
    public NewTopic tasksTopic() {
        // NewTopic(name, numPartitions, replicationFactor)
        // Using 3 partitions and replication factor 1 (single-node dev setup)
        return new NewTopic(tasksTopic, 3, (short) 1);
    }

    // =========================================================================
    // Share Consumer Properties Bean
    // =========================================================================

    /**
     * Creates and returns a Properties object configured for KafkaShareConsumer.
     *
     * This Properties object is passed directly to the KafkaShareConsumer
     * constructor:
     *   KafkaShareConsumer<String, String> consumer = new KafkaShareConsumer<>(props);
     *
     * CRITICAL PROPERTY: "group.type" = "share"
     * This is the magic switch that makes this a share consumer.
     * Without it, the consumer would try to join a traditional consumer group.
     *
     * PROPERTIES THAT DO NOT APPLY to share consumers:
     *   - enable.auto.commit (share consumers don't commit offsets)
     *   - auto.commit.interval.ms (not applicable)
     *   - partition.assignment.strategy (no partition assignment in share groups)
     *   - auto.offset.reset (replaced by share.auto.offset.reset)
     *   - max.poll.interval.ms (not used for share consumer liveness)
     */
    @Bean(name = "shareConsumerProperties")
    public Properties shareConsumerProperties() {
        Properties props = new Properties();

        // =====================================================================
        // Connection Properties
        // =====================================================================

        // bootstrap.servers: Initial brokers to connect to for cluster discovery.
        // The consumer will discover all other brokers from these seed brokers.
        props.put("bootstrap.servers", bootstrapServers);

        // =====================================================================
        // Share Group Identity
        // =====================================================================

        // group.id: The name of the share group this consumer belongs to.
        // All consumers with the same group.id form a share group and
        // records are distributed among them.
        props.put("group.id", shareGroupId);

        // group.type: THIS IS THE KEY PROPERTY.
        // Setting this to "share" tells Kafka that this consumer should use
        // the share group protocol instead of the traditional consumer group
        // protocol.
        //
        // Possible values:
        //   "consumer" (default) - Traditional consumer group
        //   "classic"            - Same as "consumer"
        //   "share"              - Share group (KIP-932)
        props.put("group.type", "share");

        // =====================================================================
        // Deserialization
        // =====================================================================

        // key.deserializer: How to convert the record key bytes back to a Java object.
        // We use StringDeserializer because our keys are task IDs (Strings).
        props.put("key.deserializer", StringDeserializer.class.getName());

        // value.deserializer: How to convert the record value bytes back to a Java object.
        // We use StringDeserializer and then manually parse JSON in the consumer.
        // This gives us more control over error handling (we can REJECT malformed JSON
        // instead of crashing the deserializer).
        //
        // Alternative: Use JsonDeserializer for automatic deserialization, but then
        // deserialization errors would throw exceptions before we can acknowledge.
        props.put("value.deserializer", StringDeserializer.class.getName());

        // =====================================================================
        // Share-Group-Specific Properties
        // =====================================================================

        // share.auto.offset.reset: Where to start consuming when no share-partition
        // state exists for this group (i.e., the group is consuming this topic for
        // the first time).
        //
        // "earliest" - Start from the beginning of the topic (process all existing records)
        // "latest"   - Start from the end (only process new records)
        //
        // NOTE: This is different from "auto.offset.reset" used by traditional consumers.
        // The property name includes "share." prefix.
        props.put("share.auto.offset.reset", "earliest");

        // =====================================================================
        // Log the configuration for debugging
        // =====================================================================
        log.info("============================================================");
        log.info("Share Consumer Configuration:");
        log.info("  bootstrap.servers    = {}", bootstrapServers);
        log.info("  group.id             = {}", shareGroupId);
        log.info("  group.type           = share");
        log.info("  share.auto.offset.reset = earliest");
        log.info("  key.deserializer     = StringDeserializer");
        log.info("  value.deserializer   = StringDeserializer");
        log.info("============================================================");

        return props;
    }
}
