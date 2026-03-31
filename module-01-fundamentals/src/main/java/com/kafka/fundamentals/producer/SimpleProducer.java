package com.kafka.fundamentals.producer;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * SimpleProducer - Demonstrates sending messages to Kafka
 *
 * This class shows two approaches to producing messages:
 *
 * 1. ASYNCHRONOUS (fire-and-forget with callback):
 *    - The send() call returns immediately with a CompletableFuture
 *    - A callback is invoked when the broker acknowledges (or fails)
 *    - The calling thread is NOT blocked
 *    - Best for: high-throughput scenarios where you don't need
 *      immediate confirmation
 *
 * 2. SYNCHRONOUS (blocking):
 *    - Calls .get() on the CompletableFuture, blocking the thread
 *      until the broker acknowledges the write
 *    - Best for: scenarios where you must guarantee the message
 *      was persisted before proceeding (e.g., before returning
 *      an HTTP response to a client)
 *
 * The KafkaTemplate is thread-safe and manages a pool of Kafka
 * Producer instances internally. You do NOT need to create one
 * per thread.
 */
@Service
public class SimpleProducer {

    private static final Logger log = LoggerFactory.getLogger(SimpleProducer.class);

    /**
     * The default topic for this module.
     * This topic is auto-created by KafkaConfig.fundamentalsTopic().
     */
    private static final String TOPIC = "fundamentals-topic";

    /**
     * KafkaTemplate is the primary interface for sending messages.
     * It is injected by Spring from the bean defined in KafkaConfig.
     */
    private final KafkaTemplate<String, String> kafkaTemplate;

    public SimpleProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Send a message ASYNCHRONOUSLY (non-blocking).
     *
     * How it works:
     * 1. kafkaTemplate.send() serializes the message and adds it to an
     *    internal buffer (RecordAccumulator)
     * 2. A background sender thread batches buffered records and sends
     *    them to the Kafka broker
     * 3. The broker writes the message to the partition leader's log
     * 4. Based on the 'acks' setting, the broker sends an acknowledgment
     * 5. The CompletableFuture completes, triggering our callback
     *
     * @param message The message payload to send
     */
    public void sendAsync(String message) {
        log.info("[Producer] Sending async message: \"{}\"", message);

        // send() returns a CompletableFuture<SendResult<K, V>>
        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(TOPIC, message);

        // Attach a callback that fires when the send completes (or fails)
        future.whenComplete((result, exception) -> {
            if (exception == null) {
                // SUCCESS: The broker acknowledged the message
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("[Producer] Sent message: \"{}\" | Topic: {} | Partition: {} | Offset: {}",
                        message,
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset());
            } else {
                // FAILURE: The message could not be sent
                // Common causes: broker down, serialization error,
                // topic doesn't exist and auto-creation is disabled
                log.error("[Producer] Failed to send message: \"{}\" | Error: {}",
                        message, exception.getMessage());
            }
        });
    }

    /**
     * Send a message with a KEY asynchronously.
     *
     * The key determines which partition the message goes to:
     * - Kafka hashes the key and maps it to a partition
     * - All messages with the SAME key go to the SAME partition
     * - This guarantees ordering for messages with the same key
     *
     * Example use case: Using orderId as the key ensures all events
     * for the same order (created, paid, shipped) go to the same
     * partition and are consumed in order.
     *
     * @param key     The message key (used for partition assignment)
     * @param message The message payload
     */
    public void sendWithKey(String key, String message) {
        log.info("[Producer] Sending message with key: \"{}\" -> \"{}\"", key, message);

        // send(topic, key, value) -- key determines the partition
        kafkaTemplate.send(TOPIC, key, message)
                .whenComplete((result, exception) -> {
                    if (exception == null) {
                        RecordMetadata metadata = result.getRecordMetadata();
                        log.info("[Producer] Sent keyed message | Key: {} | Topic: {} | Partition: {} | Offset: {}",
                                key,
                                metadata.topic(),
                                metadata.partition(),
                                metadata.offset());
                    } else {
                        log.error("[Producer] Failed to send keyed message | Key: {} | Error: {}",
                                key, exception.getMessage());
                    }
                });
    }

    /**
     * Send a message SYNCHRONOUSLY (blocking).
     *
     * This blocks the calling thread until the broker acknowledges
     * the message. Use this when you MUST know the message was
     * persisted before continuing (e.g., before returning an HTTP
     * 200 response to a client).
     *
     * Trade-off: Lower throughput (thread is blocked), but you get
     * immediate confirmation.
     *
     * @param message The message payload
     * @return SendResult containing the metadata (topic, partition, offset)
     * @throws Exception if the send fails (broker down, timeout, etc.)
     */
    public SendResult<String, String> sendSync(String message) throws Exception {
        log.info("[Producer] Sending sync message: \"{}\"", message);

        // .get() blocks until the broker acknowledges or an error occurs
        // You can also use .get(timeout, unit) to set a maximum wait time:
        // .get(10, TimeUnit.SECONDS)
        SendResult<String, String> result = kafkaTemplate.send(TOPIC, message).get();

        RecordMetadata metadata = result.getRecordMetadata();
        log.info("[Producer] Sync send complete | Topic: {} | Partition: {} | Offset: {}",
                metadata.topic(),
                metadata.partition(),
                metadata.offset());

        return result;
    }
}
