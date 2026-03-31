package com.kafka.advancedproducers.producer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Demonstrates sending Kafka messages with custom headers.
 *
 * WHAT ARE KAFKA HEADERS?
 * Headers are key-value metadata pairs attached to a ProducerRecord.
 * - Keys are Strings
 * - Values are byte arrays (byte[])
 * - Multiple headers can share the same key
 * - Headers are NOT used for partitioning (only the key is)
 * - Headers are NOT included in key/value serialization
 * - Headers survive topic compaction
 *
 * COMMON USE CASES:
 * 1. Distributed tracing: correlation-id, trace-id, span-id
 * 2. Schema metadata: content-type, schema-version
 * 3. Routing hints: consumers can filter by headers without deserializing the value
 * 4. Audit trail: source-system, user-id, request-id
 * 5. Error handling: retry-count, original-topic (for DLT messages)
 *
 * WHY HEADERS INSTEAD OF MESSAGE VALUE?
 * - Headers can be read without deserializing the payload
 * - They decouple metadata from business data
 * - They don't affect partitioning or compaction
 * - Interceptors and middleware can process headers generically
 */
@Component
public class HeaderProducer {

    private static final Logger log = LoggerFactory.getLogger(HeaderProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.transactional.topics.headers-demo:headers-demo-topic}")
    private String topic;

    public HeaderProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Sends a message with standard tracing headers.
     *
     * Headers added:
     * - correlation-id: Unique ID for tracing this request across services
     * - source-system: Identifies which service produced the message
     * - content-type: Describes the payload format
     * - timestamp: When the message was created at the application level
     *
     * IMPLEMENTATION NOTES:
     * - We build a ProducerRecord manually (instead of using KafkaTemplate.send(topic, key, value))
     *   because headers can only be set on a ProducerRecord.
     * - Header values must be byte[]. We convert strings using UTF-8 encoding.
     * - The correlation-id is a UUID that should be propagated through the entire
     *   processing chain for end-to-end tracing.
     *
     * @param key   Message key
     * @param value Message value
     * @return CompletableFuture with the send result
     */
    public CompletableFuture<SendResult<String, String>> sendWithTracingHeaders(
            String key, String value) {

        String correlationId = UUID.randomUUID().toString();

        // Build headers list
        List<Header> headers = new ArrayList<>();
        headers.add(new RecordHeader("correlation-id",
                correlationId.getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader("source-system",
                "advanced-producers-module".getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader("content-type",
                "application/json".getBytes(StandardCharsets.UTF_8)));
        headers.add(new RecordHeader("timestamp",
                String.valueOf(Instant.now().toEpochMilli()).getBytes(StandardCharsets.UTF_8)));

        // Create ProducerRecord with headers
        // Constructor: ProducerRecord(topic, partition, timestamp, key, value, headers)
        // We pass null for partition and timestamp to use defaults
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, null, null, key, value, headers);

        log.info("Sending message with tracing headers: key={}, correlationId={}", key, correlationId);

        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Message with headers sent: partition={}, offset={}, correlationId={}",
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        correlationId);
            } else {
                log.error("Failed to send message with headers: {}", ex.getMessage());
            }
        });

        return future;
    }

    /**
     * Sends a message with custom business headers.
     *
     * This demonstrates how to attach arbitrary metadata to messages.
     * The consumer can read these headers without deserializing the value body,
     * which is useful for:
     * - Routing decisions (e.g., route to different handlers based on event-type)
     * - Filtering (e.g., skip messages with certain schema versions)
     * - Audit logging
     *
     * @param key             Message key
     * @param value           Message value
     * @param eventType       Type of event (e.g., "ORDER_CREATED", "ORDER_CANCELLED")
     * @param schemaVersion   Schema version for the payload (e.g., "v2")
     * @param priority        Message priority (e.g., "HIGH", "LOW")
     * @return CompletableFuture with the send result
     */
    public CompletableFuture<SendResult<String, String>> sendWithCustomHeaders(
            String key,
            String value,
            String eventType,
            String schemaVersion,
            String priority) {

        RecordHeaders headers = new RecordHeaders();
        headers.add("event-type", eventType.getBytes(StandardCharsets.UTF_8));
        headers.add("schema-version", schemaVersion.getBytes(StandardCharsets.UTF_8));
        headers.add("priority", priority.getBytes(StandardCharsets.UTF_8));
        headers.add("produced-at", Instant.now().toString().getBytes(StandardCharsets.UTF_8));

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, null, null, key, value, headers);

        log.info("Sending message with custom headers: key={}, eventType={}, schemaVersion={}",
                key, eventType, schemaVersion);

        return kafkaTemplate.send(record);
    }

    /**
     * Demonstrates that multiple headers can share the same key.
     *
     * This is unusual but valid in Kafka. A use case is tagging a message
     * with multiple categories or routing destinations.
     *
     * When consuming, use record.headers().headers("tag") to get all values
     * for the "tag" key (returns an Iterable).
     *
     * @param key   Message key
     * @param value Message value
     * @param tags  Multiple tag values to attach under the same "tag" header key
     * @return CompletableFuture with the send result
     */
    public CompletableFuture<SendResult<String, String>> sendWithMultiValueHeaders(
            String key, String value, List<String> tags) {

        List<Header> headers = new ArrayList<>();

        // Add multiple headers with the same key "tag"
        for (String tag : tags) {
            headers.add(new RecordHeader("tag", tag.getBytes(StandardCharsets.UTF_8)));
        }

        // Also add a count header for convenience
        headers.add(new RecordHeader("tag-count",
                String.valueOf(tags.size()).getBytes(StandardCharsets.UTF_8)));

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, null, null, key, value, headers);

        log.info("Sending message with {} tags: key={}, tags={}", tags.size(), key, tags);

        return kafkaTemplate.send(record);
    }
}
