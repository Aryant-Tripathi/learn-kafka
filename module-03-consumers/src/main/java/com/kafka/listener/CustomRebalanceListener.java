package com.kafka.listener;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.stereotype.Component;

import java.util.Collection;

/**
 * =============================================================================
 * CustomRebalanceListener - Hooking into Consumer Rebalancing
 * =============================================================================
 *
 * WHAT IS REBALANCING?
 *
 * When the consumer group membership changes (a consumer joins, leaves, or
 * crashes), Kafka must redistribute partitions. This is called a "rebalance."
 *
 * The rebalance process:
 *   1. TRIGGER: A consumer joins, leaves, crashes, or a new topic/partition
 *      is added.
 *   2. REVOKE: The Group Coordinator tells consumers which partitions are
 *      being taken away from them.
 *   3. ASSIGN: The coordinator tells consumers which partitions they now own.
 *
 * WHY LISTEN TO REBALANCE EVENTS?
 *
 *   - Flush buffers before partitions are revoked (prevent data loss)
 *   - Commit offsets for revoked partitions (prevent duplicate processing)
 *   - Initialize state for newly assigned partitions (e.g., local caches)
 *   - Log partition assignments for monitoring/debugging
 *   - Seek to a specific offset on assignment (replay from a timestamp)
 *
 * REBALANCING STRATEGIES:
 *
 *   EAGER (stop-the-world):
 *     - ALL partitions are revoked from ALL consumers
 *     - Then ALL partitions are reassigned
 *     - During rebalance, NO consumer is processing -> downtime
 *     - Used by: RangeAssignor, RoundRobinAssignor
 *
 *   COOPERATIVE (incremental):
 *     - Only AFFECTED partitions are revoked and reassigned
 *     - Unaffected consumers continue processing without interruption
 *     - Multiple rebalance rounds may occur
 *     - Used by: CooperativeStickyAssignor
 *
 * SPRING KAFKA INTEGRATION:
 *
 *   Spring provides ConsumerAwareRebalanceListener which extends the native
 *   Kafka ConsumerRebalanceListener with access to the Consumer instance.
 *   This lets you do things like seek to specific offsets.
 *
 *   To use this listener with @KafkaListener, register it on the
 *   ConcurrentKafkaListenerContainerFactory via:
 *     factory.getContainerProperties().setConsumerRebalanceListener(listener);
 *
 *   Or implement it in a separate bean and reference it.
 */
@Component
public class CustomRebalanceListener implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(CustomRebalanceListener.class);

    /**
     * Called BEFORE partitions are revoked from this consumer.
     *
     * This is your last chance to:
     *   - Commit offsets for partitions being taken away
     *   - Flush any in-memory buffers
     *   - Close resources tied to specific partitions
     *
     * IMPORTANT: In eager rebalancing, ALL partitions are revoked.
     *            In cooperative rebalancing, only the affected ones are.
     *
     * @param consumer   the KafkaConsumer instance (use for commitSync, seek, etc.)
     * @param partitions the partitions being revoked
     */
    @Override
    public void onPartitionsRevoked(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        log.warn("[Rebalance] Partitions REVOKED: {}", partitions);

        // Example: Commit offsets synchronously for revoked partitions
        // to ensure no records are reprocessed after rebalance.
        if (!partitions.isEmpty()) {
            log.info("[Rebalance] Committing offsets for revoked partitions...");
            consumer.commitSync();
            log.info("[Rebalance] Offsets committed successfully for revoked partitions");
        }

        // Example: Flush any in-memory state for these partitions
        for (TopicPartition partition : partitions) {
            log.info("[Rebalance] Cleaning up state for {}-{}",
                    partition.topic(), partition.partition());
            // flushBuffer(partition);
            // closePartitionResources(partition);
        }
    }

    /**
     * Called AFTER partitions are assigned to this consumer.
     *
     * Use this to:
     *   - Initialize state for newly assigned partitions
     *   - Seek to a specific offset (e.g., replay from a timestamp)
     *   - Log the assignment for monitoring
     *
     * @param consumer   the KafkaConsumer instance
     * @param partitions the partitions newly assigned
     */
    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        log.info("[Rebalance] Partitions ASSIGNED: {}", partitions);

        // Example: Log the current committed offset for each new partition
        for (TopicPartition partition : partitions) {
            var committed = consumer.committed(java.util.Set.of(partition));
            var offsetMeta = committed.get(partition);
            long committedOffset = (offsetMeta != null) ? offsetMeta.offset() : -1;
            log.info("[Rebalance] {}-{}: committed offset = {}",
                    partition.topic(), partition.partition(), committedOffset);
        }

        // =====================================================================
        // ADVANCED: Seek to a specific offset on assignment
        // =====================================================================
        // Uncomment to replay from the beginning of each partition:
        //   consumer.seekToBeginning(partitions);
        //
        // Uncomment to skip to the end (only new messages):
        //   consumer.seekToEnd(partitions);
        //
        // Uncomment to seek to a specific timestamp:
        //   Map<TopicPartition, Long> timestampMap = partitions.stream()
        //       .collect(Collectors.toMap(tp -> tp, tp -> targetTimestamp));
        //   Map<TopicPartition, OffsetAndTimestamp> offsets =
        //       consumer.offsetsForTimes(timestampMap);
        //   offsets.forEach((tp, ot) -> {
        //       if (ot != null) consumer.seek(tp, ot.offset());
        //   });
    }

    /**
     * Called when partitions are lost (ungraceful removal, e.g., crash detected).
     *
     * Unlike onPartitionsRevoked, this is called when the consumer did NOT
     * have a chance to commit offsets gracefully. The partitions have already
     * been reassigned to another consumer.
     *
     * Use this for cleanup only -- do NOT try to commit offsets here,
     * because the partitions no longer belong to this consumer.
     */
    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        log.error("[Rebalance] Partitions LOST (ungraceful): {}", partitions);

        // Only cleanup -- no offset commits!
        for (TopicPartition partition : partitions) {
            log.warn("[Rebalance] Lost partition {}-{}. State may be inconsistent.",
                    partition.topic(), partition.partition());
            // discardPartitionState(partition);
        }
    }
}
