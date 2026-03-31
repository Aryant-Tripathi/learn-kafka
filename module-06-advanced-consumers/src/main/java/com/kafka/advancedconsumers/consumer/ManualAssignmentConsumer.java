package com.kafka.advancedconsumers.consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Demonstrates manual partition assignment using assign() instead of subscribe().
 *
 * SUBSCRIBE vs ASSIGN:
 *
 * subscribe():
 *   - Joins a consumer group
 *   - Group coordinator assigns partitions automatically
 *   - Rebalancing occurs when consumers join/leave
 *   - Partition assignment can change at any time
 *   - Used by @KafkaListener by default
 *
 * assign():
 *   - Does NOT join a consumer group (even if group.id is set)
 *   - YOU choose exactly which partitions to consume
 *   - NO rebalancing ever occurs
 *   - Partition assignment is static until you call assign() again
 *   - If this consumer dies, its partitions are NOT redistributed
 *
 * WHEN TO USE MANUAL ASSIGNMENT:
 * 1. Replay/recovery tools that read specific partitions and offsets
 * 2. Standby consumers that mirror all partitions for local caching
 * 3. ETL jobs where each instance processes a fixed set of partitions
 * 4. Testing and debugging tools
 * 5. When you need to avoid the overhead and unpredictability of rebalancing
 *
 * IMPLEMENTATION APPROACH:
 * Since Spring Kafka's @KafkaListener always uses subscribe(), we create
 * a KafkaConsumer directly and manage the poll loop ourselves in a separate thread.
 * The consumer can be started/stopped via REST endpoints.
 */
@Component
public class ManualAssignmentConsumer {

    private static final Logger log = LoggerFactory.getLogger(ManualAssignmentConsumer.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.topics.manual-assign:manual-assign-topic}")
    private String defaultTopic;

    /**
     * Flag to control the poll loop.
     * AtomicBoolean for thread-safe access from the REST controller thread
     * and the consumer poll thread.
     */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * The raw KafkaConsumer instance. Created when start() is called.
     * Not thread-safe -- only accessed from the poll loop thread.
     * The only exception is wakeup(), which is thread-safe.
     */
    private volatile KafkaConsumer<String, String> consumer;

    /**
     * The poll loop thread.
     */
    private Thread pollThread;

    /**
     * Starts the manual assignment consumer.
     *
     * Creates a KafkaConsumer, assigns specific partitions, optionally seeks
     * to a specific offset, and begins the poll loop in a separate thread.
     *
     * @param topic      The topic to consume from
     * @param partitions List of partition numbers to assign
     * @param startOffset Starting offset (-1 = beginning, -2 = end, >= 0 = specific offset)
     */
    public void start(String topic, List<Integer> partitions, long startOffset) {
        if (running.get()) {
            log.warn("Consumer is already running. Stop it first.");
            return;
        }

        log.info("Starting manual assignment consumer: topic={}, partitions={}, startOffset={}",
                topic, partitions, startOffset);

        // Build consumer properties
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // group.id is optional with assign() but useful for offset storage
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "manual-assignment-group");

        // Disable auto-commit for manual control
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Read committed messages only (transactional support)
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        // Create the consumer
        consumer = new KafkaConsumer<>(props);

        // Create TopicPartition list
        List<TopicPartition> topicPartitions = partitions.stream()
                .map(p -> new TopicPartition(topic, p))
                .toList();

        // ASSIGN (not subscribe!) -- this is the key difference
        // No group coordinator is contacted. No rebalancing will occur.
        consumer.assign(topicPartitions);
        log.info("Assigned partitions: {}", topicPartitions);

        // Seek to the desired starting position
        if (startOffset == -1) {
            // Seek to beginning: replay all data from the start
            consumer.seekToBeginning(topicPartitions);
            log.info("Seeked to beginning of all assigned partitions");
        } else if (startOffset == -2) {
            // Seek to end: only consume new messages
            consumer.seekToEnd(topicPartitions);
            log.info("Seeked to end of all assigned partitions");
        } else if (startOffset >= 0) {
            // Seek to specific offset on all assigned partitions
            topicPartitions.forEach(tp -> consumer.seek(tp, startOffset));
            log.info("Seeked all assigned partitions to offset: {}", startOffset);
        }

        // Start the poll loop in a separate thread
        running.set(true);
        pollThread = new Thread(this::pollLoop, "manual-consumer-thread");
        pollThread.setDaemon(true);
        pollThread.start();

        log.info("Manual assignment consumer started");
    }

    /**
     * The main poll loop.
     *
     * Runs in a dedicated thread and continuously polls for records.
     * Exits cleanly when running is set to false.
     *
     * IMPORTANT:
     * - KafkaConsumer is NOT thread-safe. All consumer methods (except wakeup())
     *   must be called from this thread only.
     * - We catch WakeupException for clean shutdown via the stop() method.
     */
    private void pollLoop() {
        try {
            while (running.get()) {
                // Poll for records. Timeout of 1000ms means we check the
                // running flag at least once per second.
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    log.info("[ManualConsumer] Received: topic={}, partition={}, " +
                                    "offset={}, key={}, value={}",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value());

                    // Process the record...
                    // In a real application, you would do actual processing here.
                }

                // Commit offsets synchronously after processing the batch.
                // With assign(), offsets are still committed to __consumer_offsets
                // and can be used to resume on restart (if you seek to committed offsets).
                if (!records.isEmpty()) {
                    consumer.commitSync();
                    log.debug("Offsets committed after processing {} records", records.count());
                }
            }
        } catch (org.apache.kafka.common.errors.WakeupException e) {
            // Expected during shutdown -- wakeup() was called from stop()
            log.info("Consumer wakeup received, shutting down poll loop");
        } catch (Exception e) {
            log.error("Unexpected error in poll loop: {}", e.getMessage(), e);
        } finally {
            // Always close the consumer to release resources and commit final offsets
            try {
                if (consumer != null) {
                    consumer.close();
                    log.info("Consumer closed");
                }
            } catch (Exception e) {
                log.error("Error closing consumer: {}", e.getMessage());
            }
            running.set(false);
        }
    }

    /**
     * Stops the manual assignment consumer.
     *
     * Uses wakeup() to interrupt the poll() call from another thread.
     * wakeup() is the ONLY KafkaConsumer method that is thread-safe.
     * It causes the next poll() call to throw WakeupException.
     */
    public void stop() {
        log.info("Stopping manual assignment consumer...");
        running.set(false);

        // wakeup() is thread-safe: interrupts the consumer's poll() call
        if (consumer != null) {
            consumer.wakeup();
        }

        // Wait for the poll thread to finish
        if (pollThread != null) {
            try {
                pollThread.join(5000); // Wait up to 5 seconds
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        log.info("Manual assignment consumer stopped");
    }

    /**
     * Returns whether the consumer is currently running.
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Clean shutdown on application exit.
     */
    @PreDestroy
    public void shutdown() {
        if (running.get()) {
            stop();
        }
    }
}
