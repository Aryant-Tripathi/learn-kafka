package com.kafka.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kafka.model.OrderEvent;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Custom Kafka Serializer for OrderEvent objects.
 *
 * This serializer demonstrates how to implement a custom serializer that:
 * 1. Converts OrderEvent POJOs to JSON byte arrays using Jackson
 * 2. Handles null values (returns null, which Kafka interprets as a tombstone)
 * 3. Properly handles serialization errors with SerializationException
 * 4. Logs the serialized byte size for monitoring
 *
 * Why write a custom serializer instead of using Spring's JsonSerializer?
 * - Full control over ObjectMapper configuration
 * - Add custom logic (encryption, compression, validation)
 * - Add monitoring/metrics for serialization
 * - Educational: understand what happens under the hood
 *
 * Usage in producer config:
 *   props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CustomSerializer.class);
 */
public class CustomSerializer implements Serializer<OrderEvent> {

    private static final Logger log = LoggerFactory.getLogger(CustomSerializer.class);

    /**
     * ObjectMapper is thread-safe and should be reused.
     * We configure it with JavaTimeModule for LocalDateTime support.
     */
    private final ObjectMapper objectMapper;

    public CustomSerializer() {
        this.objectMapper = new ObjectMapper();
        // Register the JavaTimeModule so Jackson can serialize LocalDateTime
        this.objectMapper.registerModule(new JavaTimeModule());
        // Write dates as strings, not timestamps
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    /**
     * Called when the serializer is first created.
     * Use this to read custom configuration from the producer properties.
     *
     * Example: you could read an encryption key or compression flag here.
     *
     * @param configs producer configuration properties
     * @param isKey   true if this serializer is for the key, false for the value
     */
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No custom configuration needed for this example.
        // In production, you might read settings like:
        //   String encryptionKey = (String) configs.get("custom.serializer.encryption.key");
        log.info("CustomSerializer configured. isKey={}", isKey);
    }

    /**
     * Serialize the OrderEvent to a byte array.
     *
     * This is the core method - called for every message sent by the producer.
     *
     * @param topic the topic the record will be sent to (can be used for topic-specific logic)
     * @param data  the OrderEvent to serialize (may be null)
     * @return byte array representation of the OrderEvent, or null if data is null
     * @throws SerializationException if serialization fails
     */
    @Override
    public byte[] serialize(String topic, OrderEvent data) {
        // Handle null values - returning null tells Kafka this is a tombstone/delete marker
        if (data == null) {
            log.debug("Received null OrderEvent for topic={}, returning null", topic);
            return null;
        }

        try {
            // Convert the OrderEvent to JSON bytes
            byte[] bytes = objectMapper.writeValueAsBytes(data);

            // Log the serialized size - useful for monitoring message sizes
            // and detecting unexpectedly large messages
            log.debug("Serialized OrderEvent [orderId={}] for topic={}: {} bytes",
                    data.getOrderId(), topic, bytes.length);

            return bytes;

        } catch (Exception e) {
            // Always wrap in SerializationException - the producer expects this type
            // Non-retriable: the producer will NOT retry serialization errors
            throw new SerializationException(
                    "Error serializing OrderEvent [orderId=" + data.getOrderId() + "]", e);
        }
    }

    /**
     * Called when the producer is closed.
     * Use this to release any resources held by the serializer.
     */
    @Override
    public void close() {
        // ObjectMapper doesn't need explicit cleanup.
        // In production, you might close a Schema Registry client or encryption provider.
        log.info("CustomSerializer closed");
    }
}
