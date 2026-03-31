package com.kafka.fundamentals.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * SimpleConsumer - Demonstrates consuming messages from Kafka
 *
 * This class uses Spring Kafka's @KafkaListener annotation, which
 * handles all the complexity of:
 *   - Creating a Kafka Consumer instance
 *   - Subscribing to the specified topic(s)
 *   - Continuously polling for new messages in a background thread
 *   - Deserializing messages (bytes -> String)
 *   - Invoking your listener method for each message
 *   - Committing offsets (tracking what has been consumed)
 *   - Handling rebalancing when consumers join/leave the group
 *
 * HOW IT WORKS UNDER THE HOOD:
 *
 * 1. When the Spring context starts, it creates a
 *    KafkaListenerContainer for each @KafkaListener method.
 *
 * 2. The container starts a background thread that calls
 *    consumer.poll() in a loop.
 *
 * 3. Each poll returns a batch of ConsumerRecords.
 *
 * 4. For each record, Spring calls your listener method.
 *
 * 5. After processing, offsets are committed (auto-commit by default).
 *
 * IMPORTANT NOTES:
 *   - The listener runs in a SEPARATE THREAD, not the main thread
 *   - If your listener throws an exception, the message can be retried
 *     or sent to a dead-letter topic (DLT) -- covered in later modules
 *   - By default, one listener = one consumer thread = one consumer
 *     in the consumer group
 */
@Service
public class SimpleConsumer {

    private static final Logger log = LoggerFactory.getLogger(SimpleConsumer.class);

    /**
     * Basic message listener.
     *
     * @KafkaListener annotation parameters:
     *   - topics: Which topic(s) to consume from. Can be a comma-separated
     *     list or a SpEL expression.
     *   - groupId: The consumer group this listener belongs to. Consumers
     *     in the same group share partitions (load balancing). Different
     *     groups each get ALL messages (broadcasting).
     *
     * The method parameter can be:
     *   - String: Just the message value
     *   - ConsumerRecord<K, V>: Full record with metadata
     *   - Message<V>: Spring Messaging abstraction
     *   - List<ConsumerRecord<K, V>>: Batch mode
     *
     * We use ConsumerRecord here to access all metadata.
     *
     * @param record The consumed Kafka record containing the message
     *               and its metadata (topic, partition, offset, key, etc.)
     */
    @KafkaListener(
            topics = "fundamentals-topic",
            groupId = "fundamentals-group"
    )
    public void consume(ConsumerRecord<String, String> record) {
        log.info("[Consumer] Received: \"{}\" | Topic: {} | Partition: {} | Offset: {} | Key: {} | Timestamp: {}",
                record.value(),       // The actual message content
                record.topic(),       // Which topic it came from
                record.partition(),   // Which partition it was in
                record.offset(),      // The offset within that partition
                record.key(),         // The message key (null if not set)
                record.timestamp()    // When the message was produced
        );

        // ============================================================
        // In a real application, you would process the message here:
        //   - Parse the message (JSON, Avro, etc.)
        //   - Execute business logic
        //   - Write to a database
        //   - Call another service
        //   - etc.
        //
        // For this module, we simply log the message.
        //
        // IMPORTANT: If this method throws an exception:
        //   - The offset is NOT committed (by default)
        //   - The message will be retried
        //   - See Module 06 for error handling strategies
        // ============================================================
    }
}
