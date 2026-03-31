package com.kafka.producer;

import com.kafka.model.OrderEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * JSON Producer - Sends OrderEvent objects serialized as JSON.
 *
 * This producer demonstrates:
 * 1. Sending complex POJOs (OrderEvent) as JSON using Spring's JsonSerializer
 * 2. Using the orderId as the Kafka key for partition affinity
 * 3. Async send with detailed callback logging
 * 4. Creating sample OrderEvent objects for testing
 *
 * The JsonSerializer (configured in KafkaProducerConfig) automatically:
 * - Converts OrderEvent to JSON using Jackson ObjectMapper
 * - Adds a __TypeId__ header containing the fully-qualified class name
 * - This header helps JsonDeserializer on the consumer side reconstruct the object
 *
 * Why use orderId as the key?
 * - All events for the same order go to the same partition
 * - This guarantees ordering per order (CREATED before SHIPPED before DELIVERED)
 * - Consumers processing a partition see events in order for each order
 */
@Service
public class JsonProducer {

    private static final Logger log = LoggerFactory.getLogger(JsonProducer.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topics.json}")
    private String topicName;

    public JsonProducer(@Qualifier("jsonKafkaTemplate") KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // =========================================================================
    // Send OrderEvent
    // =========================================================================

    /**
     * Send an OrderEvent to Kafka as JSON.
     *
     * The orderId is used as the key to ensure partition affinity:
     * all events for the same order land in the same partition.
     *
     * @param orderEvent the order event to send
     */
    public void sendOrderEvent(OrderEvent orderEvent) {
        log.info("Sending OrderEvent: orderId={}, status={}",
                orderEvent.getOrderId(), orderEvent.getStatus());

        // Use orderId as the key for partition affinity
        // JsonSerializer handles the value serialization automatically
        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(topicName, orderEvent.getOrderId(), orderEvent);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Failed to send OrderEvent [orderId={}]: {}",
                        orderEvent.getOrderId(), exception.getMessage(), exception);
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                log.info("OrderEvent sent successfully: orderId={}, topic={}, partition={}, offset={}",
                        orderEvent.getOrderId(), metadata.topic(),
                        metadata.partition(), metadata.offset());
            }
        });
    }

    // =========================================================================
    // Convenience: Send with individual fields
    // =========================================================================

    /**
     * Create and send an OrderEvent from individual parameters.
     * Useful for REST endpoint testing.
     *
     * @param customerId the customer ID
     * @param product    the product name
     * @param quantity   the quantity ordered
     * @param price      the total price
     */
    public void sendOrder(String customerId, String product, int quantity, BigDecimal price) {
        OrderEvent event = new OrderEvent(
                UUID.randomUUID().toString(),   // Generate a unique orderId
                customerId,
                product,
                quantity,
                price,
                OrderEvent.OrderStatus.CREATED,
                LocalDateTime.now()
        );
        sendOrderEvent(event);
    }

    // =========================================================================
    // Sample: Send a batch of test events
    // =========================================================================

    /**
     * Send a batch of sample OrderEvent messages for testing.
     * Demonstrates sending multiple messages with the same key (orderId)
     * to show ordering within a partition.
     *
     * @param count number of sample events to send
     */
    public void sendSampleBatch(int count) {
        log.info("Sending batch of {} sample OrderEvents", count);

        for (int i = 0; i < count; i++) {
            OrderEvent event = new OrderEvent(
                    "order-" + (i + 1),
                    "customer-" + ((i % 5) + 1),     // Rotate through 5 customers
                    "product-" + ((i % 10) + 1),      // Rotate through 10 products
                    (i % 5) + 1,                       // Quantity 1-5
                    BigDecimal.valueOf(19.99 * ((i % 5) + 1)),
                    OrderEvent.OrderStatus.CREATED,
                    LocalDateTime.now()
            );
            sendOrderEvent(event);
        }

        log.info("Batch of {} OrderEvents submitted", count);
    }
}
