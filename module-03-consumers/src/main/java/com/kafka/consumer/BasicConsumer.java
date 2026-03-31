package com.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * =============================================================================
 * BasicConsumer - Simple @KafkaListener Example
 * =============================================================================
 *
 * This is the simplest way to consume Kafka messages with Spring Boot.
 * The @KafkaListener annotation does all the heavy lifting:
 *
 *   1. Creates a KafkaConsumer under the hood
 *   2. Subscribes to the specified topic(s)
 *   3. Continuously calls poll() in a background thread
 *   4. Routes each record to the annotated method
 *   5. Manages offsets based on the container's ack-mode
 *
 * WHAT HAPPENS UNDER THE HOOD:
 *
 *   @KafkaListener triggers Spring to create a MessageListenerContainer.
 *   The container wraps a KafkaConsumer and runs a poll loop:
 *
 *     while (running) {
 *         ConsumerRecords records = consumer.poll(Duration.ofMillis(pollTimeout));
 *         for (ConsumerRecord record : records) {
 *             invokeListenerMethod(record);  // <-- your @KafkaListener method
 *         }
 *         // commit offsets based on ack-mode
 *     }
 *
 * LEARNING POINTS:
 *   - You can inject metadata via @Header annotations (partition, offset, key, etc.)
 *   - Or receive the raw ConsumerRecord for full access
 *   - The containerFactory attribute selects which factory to use
 *   - groupId on the annotation overrides the default from application.yml
 */
@Component
public class BasicConsumer {

    private static final Logger log = LoggerFactory.getLogger(BasicConsumer.class);

    // =========================================================================
    // Style 1: Minimal - just the payload
    // =========================================================================

    /**
     * Simplest possible listener: receives just the message value as a String.
     * Metadata (partition, offset, key) is not available in this style.
     *
     * Use this when:
     *   - You don't need message metadata
     *   - The value is all that matters (e.g., simple logging)
     */
    @KafkaListener(
            topics = "${app.kafka.topics.basic}",
            groupId = "${app.kafka.consumer-groups.basic}",
            containerFactory = "defaultKafkaListenerContainerFactory"
    )
    public void consumeSimple(
            @Payload String message,
            Acknowledgment acknowledgment) {

        log.info("[BasicConsumer] Received message: {}", message);

        // Acknowledge the message (commits the offset).
        // Since we use MANUAL_IMMEDIATE ack mode, the offset is committed
        // to Kafka immediately when this line executes.
        acknowledgment.acknowledge();
    }

    // =========================================================================
    // Style 2: With headers - access metadata via @Header
    // =========================================================================

    /**
     * Listener that extracts metadata from Kafka headers.
     * This is useful for logging, debugging, or routing logic.
     *
     * Available headers (KafkaHeaders constants):
     *   RECEIVED_TOPIC, RECEIVED_PARTITION, OFFSET, RECEIVED_KEY,
     *   RECEIVED_TIMESTAMP, TIMESTAMP_TYPE, GROUP_ID, etc.
     */
    // Uncomment to activate (commented to avoid double-consuming the same topic):
    /*
    @KafkaListener(
            topics = "${app.kafka.topics.basic}",
            groupId = "${app.kafka.consumer-groups.basic}-headers",
            containerFactory = "defaultKafkaListenerContainerFactory"
    )
    */
    public void consumeWithHeaders(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            Acknowledgment acknowledgment) {

        log.info("[BasicConsumer] topic={}, partition={}, offset={}, key={}, value={}",
                topic, partition, offset, key, message);

        acknowledgment.acknowledge();
    }

    // =========================================================================
    // Style 3: Full ConsumerRecord - maximum control
    // =========================================================================

    /**
     * Receives the raw ConsumerRecord, giving access to ALL metadata:
     *   - topic, partition, offset, key, value
     *   - timestamp, timestampType
     *   - headers (custom headers set by the producer)
     *   - serializedKeySize, serializedValueSize
     *   - leaderEpoch
     *
     * Use this when you need to inspect headers or make routing decisions
     * based on metadata.
     */
    // Uncomment to activate:
    /*
    @KafkaListener(
            topics = "${app.kafka.topics.basic}",
            groupId = "${app.kafka.consumer-groups.basic}-record",
            containerFactory = "defaultKafkaListenerContainerFactory"
    )
    */
    public void consumeRecord(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.info("[BasicConsumer] Full record: topic={}, partition={}, offset={}, " +
                        "key={}, value={}, timestamp={}, headers={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                record.timestamp(),
                record.headers());

        acknowledgment.acknowledge();
    }
}
