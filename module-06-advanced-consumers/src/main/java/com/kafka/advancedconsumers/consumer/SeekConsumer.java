package com.kafka.advancedconsumers.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Demonstrates seek operations within a Spring Kafka listener.
 *
 * SEEK OPERATIONS allow a consumer to move its read position to:
 * - The beginning of a partition (replay all data)
 * - The end of a partition (skip to latest)
 * - A specific offset (resume from checkpoint)
 * - An offset corresponding to a timestamp (time-based replay)
 *
 * HOW IT WORKS IN SPRING KAFKA:
 *
 * 1. Implement ConsumerSeekAware interface
 * 2. registerSeekCallback() is called when the listener starts
 *    - Store the callback for later use
 * 3. onPartitionsAssigned() is called after partition assignment
 *    - Can perform initial seeks here (e.g., always start from beginning)
 * 4. Use the stored callback from REST endpoints or other triggers
 *
 * IMPORTANT NOTES:
 * - Seek changes the LOCAL consumer position, not the committed offset.
 *   After seeking, you must commit the new offset explicitly if you want
 *   the position to survive a restart.
 * - Seek operations take effect on the NEXT poll() call.
 * - You can only seek to partitions that are assigned to this consumer.
 *
 * THREAD SAFETY:
 * The ConsumerSeekCallback is thread-safe and can be called from any thread
 * (e.g., from a REST controller). Spring Kafka handles the synchronization
 * with the consumer thread internally.
 */
@Component
public class SeekConsumer implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(SeekConsumer.class);

    /**
     * Store callbacks per TopicPartition for thread-safe seek operations.
     * This map is populated in onPartitionsAssigned() and used by external
     * callers (e.g., REST controller) to trigger seeks.
     */
    private final Map<TopicPartition, ConsumerSeekCallback> seekCallbacks =
            new ConcurrentHashMap<>();

    /**
     * General callback (not partition-specific) for convenience methods.
     */
    private volatile ConsumerSeekCallback generalCallback;

    /**
     * Called once when the listener container starts.
     * The callback can be used to seek at any time during the consumer's lifecycle.
     */
    @Override
    public void registerSeekCallback(ConsumerSeekCallback callback) {
        this.generalCallback = callback;
        log.info("Seek callback registered");
    }

    /**
     * Called when partitions are assigned to this consumer.
     *
     * This is the ideal place to perform initial seeks, for example:
     * - seekToBeginning for full replay
     * - seekToEnd for "start fresh" behavior
     * - seek to a checkpoint stored in an external database
     *
     * @param assignments Map of TopicPartition to the current committed offset
     * @param callback    Seek callback for performing seeks
     */
    @Override
    public void onPartitionsAssigned(
            Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback) {

        log.info("Partitions assigned: {}", assignments.keySet());

        // Store per-partition callbacks for later use
        assignments.keySet().forEach(tp -> seekCallbacks.put(tp, callback));

        // Example: Uncomment to always start from the beginning on assignment
        // assignments.keySet().forEach(tp -> callback.seekToBeginning(tp.topic(), tp.partition()));
    }

    /**
     * Called when partitions are revoked (before rebalance).
     * Clean up stored callbacks for revoked partitions.
     */
    @Override
    public void onPartitionsRevoked(java.util.Collection<TopicPartition> partitions) {
        log.info("Partitions revoked: {}", partitions);
        partitions.forEach(seekCallbacks::remove);
    }

    /**
     * Main listener that processes messages from the seek-demo topic.
     *
     * Uses manual acknowledgment (ack-mode: manual_immediate in application.yml)
     * so that we control exactly when offsets are committed.
     * After a seek, you may want to process records without committing
     * (for read-only replay) or commit to save the new position.
     */
    @KafkaListener(
            topics = "${kafka.topics.seek-demo:seek-demo-topic}",
            groupId = "seek-consumer-group",
            id = "seekConsumerContainer"
    )
    public void consume(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Consumed: topic={}, partition={}, offset={}, key={}, value={}",
                topic, partition, offset, record.key(), record.value());

        // Process the record...

        // Acknowledge (commit offset) after successful processing
        acknowledgment.acknowledge();
    }

    // -------------------------------------------------------
    // Public methods for triggering seeks from REST controller
    // -------------------------------------------------------

    /**
     * Seek all assigned partitions of a topic to the beginning.
     *
     * USE CASE: Full data replay. After this seek, the next poll() returns
     * records starting from offset 0 (or the earliest retained offset if
     * log retention has deleted older segments).
     *
     * @param topic The topic to seek
     */
    public void seekToBeginning(String topic) {
        log.info("Seeking to beginning for all partitions of topic: {}", topic);

        seekCallbacks.forEach((tp, callback) -> {
            if (tp.topic().equals(topic)) {
                log.info("Seeking to beginning: {}", tp);
                callback.seekToBeginning(tp.topic(), tp.partition());
            }
        });
    }

    /**
     * Seek all assigned partitions of a topic to the end.
     *
     * USE CASE: Skip all existing data and only consume new messages.
     * After this seek, the next poll() returns only messages produced
     * AFTER the seek was performed.
     *
     * @param topic The topic to seek
     */
    public void seekToEnd(String topic) {
        log.info("Seeking to end for all partitions of topic: {}", topic);

        seekCallbacks.forEach((tp, callback) -> {
            if (tp.topic().equals(topic)) {
                log.info("Seeking to end: {}", tp);
                callback.seekToEnd(tp.topic(), tp.partition());
            }
        });
    }

    /**
     * Seek a specific partition to a specific offset.
     *
     * USE CASE: Resume from a checkpoint, or skip past known-bad records.
     *
     * @param topic     The topic
     * @param partition The partition number
     * @param offset    The target offset
     */
    public void seekToOffset(String topic, int partition, long offset) {
        log.info("Seeking to offset: topic={}, partition={}, offset={}", topic, partition, offset);

        TopicPartition tp = new TopicPartition(topic, partition);
        ConsumerSeekCallback callback = seekCallbacks.get(tp);

        if (callback != null) {
            callback.seek(topic, partition, offset);
            log.info("Seek completed: {}-{} -> offset {}", topic, partition, offset);
        } else {
            log.warn("No callback found for partition: {}. " +
                    "Is this partition assigned to this consumer?", tp);
        }
    }

    /**
     * Seek all assigned partitions of a topic to a specific timestamp.
     *
     * USE CASE: Time-based replay. For example, "replay everything from
     * the last 2 hours" by passing System.currentTimeMillis() - 7200000.
     *
     * HOW IT WORKS:
     * 1. The callback sends a ListOffsetsRequest to each partition's leader
     * 2. The broker binary-searches its time index for the first offset >= timestamp
     * 3. The consumer seeks to those offsets
     *
     * NOTE: Accuracy depends on message.timestamp.type:
     * - CreateTime (default): Uses the producer's timestamp (accurate)
     * - LogAppendTime: Uses the broker's append time (less predictable)
     *
     * @param topic     The topic
     * @param timestamp Epoch milliseconds to seek to
     */
    public void seekToTimestamp(String topic, long timestamp) {
        log.info("Seeking to timestamp: topic={}, timestamp={}", topic, timestamp);

        seekCallbacks.forEach((tp, callback) -> {
            if (tp.topic().equals(topic)) {
                log.info("Seeking to timestamp for {}: {}", tp, timestamp);
                callback.seekToTimestamp(tp.topic(), tp.partition(), timestamp);
            }
        });
    }

    /**
     * Returns the set of currently assigned partitions.
     * Useful for the REST controller to show what partitions are available for seeking.
     */
    public Map<TopicPartition, ConsumerSeekCallback> getAssignedPartitions() {
        return Map.copyOf(seekCallbacks);
    }
}
