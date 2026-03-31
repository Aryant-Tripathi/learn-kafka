package com.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * =============================================================================
 * ManualOffsetConsumer - At-Least-Once Delivery with Manual Acknowledgment
 * =============================================================================
 *
 * WHY MANUAL OFFSET MANAGEMENT?
 *
 * With auto-commit (enable.auto.commit=true), offsets are committed on a timer.
 * This creates two problems:
 *
 *   Problem 1: Data Loss (at-most-once)
 *     1. Consumer polls records
 *     2. Auto-commit fires, commits offset to Kafka
 *     3. Consumer crashes BEFORE finishing processing
 *     4. On restart, Kafka says "you already committed offset X"
 *     5. Records between the commit and the crash are LOST
 *
 *   Problem 2: Duplicate Processing (at-least-once, but uncontrolled)
 *     1. Consumer polls records, starts processing
 *     2. Consumer finishes processing but crashes before auto-commit fires
 *     3. On restart, records are redelivered -> duplicates
 *
 * With MANUAL commit, you decide exactly when to acknowledge:
 *
 *   1. Receive the record
 *   2. Process it (write to DB, call API, etc.)
 *   3. THEN acknowledge -> offset committed
 *
 * If you crash between 1 and 3, the record is redelivered (at-least-once).
 * If you crash after 3, the offset is already committed (no redelivery).
 *
 * DELIVERY SEMANTICS CHEAT SHEET:
 *
 *   At-most-once:  Commit BEFORE processing. Fast, but data loss on failure.
 *   At-least-once: Commit AFTER processing. Safe, but duplicates on failure.
 *   Exactly-once:  Use Kafka transactions + read_committed isolation level.
 *                  Or use idempotent writes in the consumer (dedup in DB).
 */
@Component
public class ManualOffsetConsumer {

    private static final Logger log = LoggerFactory.getLogger(ManualOffsetConsumer.class);

    /**
     * At-least-once consumer: acknowledges AFTER successful processing.
     *
     * The manualKafkaListenerContainerFactory has:
     *   - enable.auto.commit = false
     *   - ack-mode = MANUAL
     *   - concurrency = 1 (ordered processing within partition)
     *
     * IMPORTANT: If your processing can fail, you must decide:
     *   - Retry in a loop? (blocks the consumer)
     *   - Send to DLT? (see ErrorHandlingConfig)
     *   - Nack and requeue? (acknowledgment.nack(Duration))
     */
    @KafkaListener(
            topics = "${app.kafka.topics.manual}",
            groupId = "${app.kafka.consumer-groups.manual}",
            containerFactory = "manualKafkaListenerContainerFactory"
    )
    public void consumeWithManualAck(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.info("[ManualOffset] Processing: partition={}, offset={}, key={}, value={}",
                record.partition(), record.offset(), record.key(), record.value());

        try {
            // ================================================================
            // STEP 1: Process the record
            // ================================================================
            // This is where your business logic goes:
            //   - Write to database
            //   - Call external API
            //   - Transform and forward to another topic
            processRecord(record);

            // ================================================================
            // STEP 2: Acknowledge ONLY after successful processing
            // ================================================================
            // This commits the offset for this record's partition.
            // With MANUAL ack mode, the commit happens on the next poll().
            // With MANUAL_IMMEDIATE, the commit happens right now.
            acknowledgment.acknowledge();
            log.info("[ManualOffset] Acknowledged: partition={}, offset={}",
                    record.partition(), record.offset());

        } catch (Exception e) {
            // ================================================================
            // STEP 3: Handle failures
            // ================================================================
            // Option A: nack() - requeue the record for retry after a delay
            //   acknowledgment.nack(Duration.ofSeconds(5));
            //   This pauses the consumer for 5 seconds, then re-delivers.
            //
            // Option B: Log and skip (effectively at-most-once for this record)
            //   acknowledgment.acknowledge();  // skip the bad record
            //
            // Option C: Let the error handler deal with it (see ErrorHandlingConfig)
            //   throw the exception -> Spring's error handler kicks in
            //
            // Here we use Option A: nack with a 5-second delay.
            log.error("[ManualOffset] Failed to process record at offset {}. " +
                    "Will retry after 5 seconds. Error: {}",
                    record.offset(), e.getMessage());
            acknowledgment.nack(java.time.Duration.ofSeconds(5));
        }
    }

    /**
     * Simulates business logic. Replace with your actual processing.
     * Throws an exception for messages containing "ERROR" to demonstrate
     * failure handling.
     */
    private void processRecord(ConsumerRecord<String, String> record) {
        // Simulate processing time
        if (record.value() != null && record.value().contains("ERROR")) {
            throw new RuntimeException("Simulated processing failure for: " + record.value());
        }

        // Simulate some work
        log.info("[ManualOffset] Successfully processed: {}", record.value());
    }
}
