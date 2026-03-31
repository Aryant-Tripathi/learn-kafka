package com.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * =============================================================================
 * BatchConsumer - Process Multiple Records Per Poll
 * =============================================================================
 *
 * WHY BATCH CONSUMPTION?
 *
 * Single-record processing has overhead for each record:
 *   - Method invocation
 *   - Potential DB round-trip
 *   - Offset commit
 *
 * Batch processing amortizes this overhead across many records:
 *   - One method invocation for N records
 *   - Batch INSERT into the database
 *   - One offset commit for the entire batch
 *
 * WHEN TO USE BATCH:
 *   - High-throughput topics (thousands of messages/second)
 *   - Bulk database writes (batch INSERT/UPDATE)
 *   - Aggregation before forwarding
 *   - When per-record latency is less important than throughput
 *
 * HOW IT WORKS:
 *
 *   1. KafkaConsumer.poll() returns up to max.poll.records records
 *   2. Spring passes ALL records to your method as a List
 *   3. You process the entire batch
 *   4. On success, ALL offsets in the batch are committed
 *
 * IMPORTANT TRADE-OFF:
 *   If processing fails mid-batch, the entire batch must be retried
 *   (since no individual offsets were committed). Design your batch
 *   processing to be idempotent!
 *
 * CONFIGURATION (in batchKafkaListenerContainerFactory):
 *   - factory.setBatchListener(true)        -> enables batch mode
 *   - ack-mode = BATCH                      -> commit after full batch
 *   - max.poll.records = 500                -> max batch size
 */
@Component
public class BatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(BatchConsumer.class);

    /**
     * Batch listener: receives a List of ConsumerRecords from a single poll().
     *
     * The method signature tells Spring Kafka this is a batch listener:
     *   - List<ConsumerRecord<K, V>>  -- full records with metadata
     *   - List<String>                -- just the values (less common)
     *
     * The Acknowledgment commits offsets for ALL records in the batch.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.batch}",
            groupId = "${app.kafka.consumer-groups.batch}",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consumeBatch(
            List<ConsumerRecord<String, String>> records,
            Acknowledgment acknowledgment) {

        log.info("[BatchConsumer] Received batch of {} records", records.size());

        try {
            // ================================================================
            // Strategy: Collect all records, then process as a batch
            // ================================================================

            // Step 1: Log batch metadata
            long minOffset = Long.MAX_VALUE;
            long maxOffset = Long.MIN_VALUE;
            for (ConsumerRecord<String, String> record : records) {
                minOffset = Math.min(minOffset, record.offset());
                maxOffset = Math.max(maxOffset, record.offset());
            }
            log.info("[BatchConsumer] Batch offset range: {} to {}", minOffset, maxOffset);

            // Step 2: Process all records
            // In production, this might be:
            //   - Build a batch INSERT statement
            //   - Aggregate values into a summary
            //   - Transform and produce to another topic
            int successCount = 0;
            int failCount = 0;
            for (ConsumerRecord<String, String> record : records) {
                try {
                    processSingleRecord(record);
                    successCount++;
                } catch (Exception e) {
                    // Option A: Fail the entire batch (rethrow)
                    // Option B: Track failures, continue with the rest
                    // Here we use Option B: log and continue
                    log.warn("[BatchConsumer] Failed to process record at offset {}: {}",
                            record.offset(), e.getMessage());
                    failCount++;
                }
            }

            log.info("[BatchConsumer] Batch complete: {} succeeded, {} failed",
                    successCount, failCount);

            // Step 3: Acknowledge the entire batch
            // This commits the highest offset in the batch.
            // Failed records are "skipped" -- design your system to handle
            // this (DLT, separate error tracking, etc.)
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("[BatchConsumer] Critical batch failure: {}", e.getMessage());
            // If we don't acknowledge, the batch will be redelivered on next poll
            // (assuming no auto-commit). This is at-least-once for the whole batch.
        }
    }

    /**
     * Process a single record within the batch.
     * This is where your per-record business logic goes.
     */
    private void processSingleRecord(ConsumerRecord<String, String> record) {
        log.debug("[BatchConsumer] Processing: partition={}, offset={}, value={}",
                record.partition(), record.offset(), record.value());

        // Simulate work -- throw for "poison pill" messages
        if (record.value() != null && record.value().contains("POISON")) {
            throw new RuntimeException("Poison pill detected: " + record.value());
        }
    }
}
