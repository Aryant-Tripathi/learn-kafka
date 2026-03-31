package com.kafka.partitioner;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Custom Kafka Partitioner demonstrating custom routing logic.
 *
 * Routing rules:
 * 1. Keys starting with "priority-" --> always go to partition 0 (dedicated priority lane)
 * 2. Keys starting with "bulk-"     --> always go to the LAST partition (bulk processing lane)
 * 3. All other non-null keys        --> murmur2 hash partitioning (same key = same partition)
 * 4. Null keys                      --> round-robin across all partitions
 *
 * Why use a custom partitioner?
 * - Priority routing: ensure high-priority messages are processed by a dedicated consumer
 * - Geographic routing: route by region to colocated consumers
 * - Weighted distribution: send more traffic to certain partitions
 * - Isolation: separate bulk/batch traffic from real-time traffic
 *
 * Registration:
 *   props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG,
 *       "com.kafka.partitioner.CustomPartitioner");
 *
 * Important considerations:
 * - The partition count might change (topics can be expanded). Your logic must handle this.
 * - Partition 0 and the last partition are always valid for a topic with >= 1 partition.
 * - This partitioner is instantiated once per KafkaProducer and must be thread-safe.
 */
public class CustomPartitioner implements Partitioner {

    private static final Logger log = LoggerFactory.getLogger(CustomPartitioner.class);

    /** Prefix for high-priority messages routed to partition 0. */
    private static final String PRIORITY_PREFIX = "priority-";

    /** Prefix for bulk messages routed to the last partition. */
    private static final String BULK_PREFIX = "bulk-";

    /** Atomic counter for round-robin assignment of null-key messages. */
    private final AtomicInteger roundRobinCounter = new AtomicInteger(0);

    /**
     * Called when the partitioner is first created.
     * Read any custom configuration here.
     *
     * You could make the prefixes configurable:
     *   props.put("custom.partitioner.priority.prefix", "urgent-");
     *
     * @param configs the producer configuration map
     */
    @Override
    public void configure(Map<String, ?> configs) {
        log.info("CustomPartitioner initialized with config keys: {}", configs.keySet());
        // Example: read custom config
        // this.priorityPrefix = (String) configs.getOrDefault(
        //     "custom.partitioner.priority.prefix", "priority-");
    }

    /**
     * Determine the partition for a given record.
     *
     * This method is called for EVERY record sent by the producer,
     * so it must be efficient and thread-safe.
     *
     * @param topic      the topic name
     * @param key        the key (may be null)
     * @param keyBytes   the serialized key bytes (may be null)
     * @param value      the value (may be null)
     * @param valueBytes the serialized value bytes (may be null)
     * @param cluster    the current cluster metadata (partition info, broker info)
     * @return the partition number (0-indexed) to send the record to
     */
    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        // Get the list of partitions for this topic
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        // --- Rule 1: Null key -> round-robin ---
        if (key == null) {
            // Use AtomicInteger for thread-safe round-robin
            int next = roundRobinCounter.getAndIncrement();
            // Handle potential integer overflow by taking absolute value
            int partition = Math.abs(next) % numPartitions;
            log.debug("Null key -> round-robin partition {} (topic={})", partition, topic);
            return partition;
        }

        String keyStr = key.toString();

        // --- Rule 2: Priority keys -> partition 0 ---
        if (keyStr.startsWith(PRIORITY_PREFIX)) {
            log.debug("Priority key '{}' -> partition 0 (topic={})", keyStr, topic);
            return 0;
        }

        // --- Rule 3: Bulk keys -> last partition ---
        if (keyStr.startsWith(BULK_PREFIX)) {
            int lastPartition = numPartitions - 1;
            log.debug("Bulk key '{}' -> partition {} (topic={})", keyStr, lastPartition, topic);
            return lastPartition;
        }

        // --- Rule 4: Default -> murmur2 hash (same as Kafka's default partitioner) ---
        // Utils.toPositive ensures we get a non-negative number
        // Utils.murmur2 is the same hash function Kafka uses internally
        int partition = Utils.toPositive(Utils.murmur2(keyBytes)) % numPartitions;
        log.debug("Default key '{}' -> murmur2 partition {} (topic={})", keyStr, partition, topic);
        return partition;
    }

    /**
     * Called when the producer is closed.
     * Release any resources held by the partitioner.
     */
    @Override
    public void close() {
        log.info("CustomPartitioner closed");
    }
}
