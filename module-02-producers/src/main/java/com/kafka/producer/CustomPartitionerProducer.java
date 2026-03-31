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
 * Producer that uses a Custom Partitioner for message routing.
 *
 * This producer demonstrates the custom partitioning strategy defined in
 * {@link com.kafka.partitioner.CustomPartitioner}:
 *
 * - Keys starting with "priority-" go to partition 0 (fast lane)
 * - Keys starting with "bulk-"     go to the last partition (bulk processing)
 * - Other keys use murmur2 hash    (default Kafka behavior)
 * - Null keys use round-robin      (even distribution)
 *
 * The custom template (customKafkaTemplate) is configured with:
 * - CustomSerializer for OrderEvent serialization
 * - CustomPartitioner for partition routing
 * - ProducerLoggingInterceptor for observability
 *
 * Use case: An e-commerce system where priority orders (same-day delivery)
 * need dedicated processing, while bulk orders (warehouse restocking)
 * can be processed separately.
 */
@Service
public class CustomPartitionerProducer {

    private static final Logger log = LoggerFactory.getLogger(CustomPartitionerProducer.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topics.partitioned}")
    private String topicName;

    public CustomPartitionerProducer(
            @Qualifier("customKafkaTemplate") KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // =========================================================================
    // Priority Order (routed to partition 0)
    // =========================================================================

    /**
     * Send a priority order that will be routed to partition 0
     * by the CustomPartitioner.
     *
     * The key is prefixed with "priority-" which the partitioner detects.
     *
     * @param customerId the customer placing the priority order
     * @param product    the product being ordered
     * @param quantity   the quantity
     * @param price      the total price
     */
    public void sendPriorityOrder(String customerId, String product,
                                   int quantity, BigDecimal price) {
        String orderId = "priority-" + UUID.randomUUID().toString();

        OrderEvent event = new OrderEvent(
                orderId, customerId, product, quantity, price,
                OrderEvent.OrderStatus.CREATED, LocalDateTime.now()
        );

        log.info("Sending PRIORITY order: orderId={}", orderId);
        sendWithCallback(orderId, event);
    }

    // =========================================================================
    // Bulk Order (routed to last partition)
    // =========================================================================

    /**
     * Send a bulk order that will be routed to the last partition
     * by the CustomPartitioner.
     *
     * The key is prefixed with "bulk-" which the partitioner detects.
     *
     * @param customerId the customer placing the bulk order
     * @param product    the product being ordered
     * @param quantity   the quantity (typically large)
     * @param price      the total price
     */
    public void sendBulkOrder(String customerId, String product,
                               int quantity, BigDecimal price) {
        String orderId = "bulk-" + UUID.randomUUID().toString();

        OrderEvent event = new OrderEvent(
                orderId, customerId, product, quantity, price,
                OrderEvent.OrderStatus.CREATED, LocalDateTime.now()
        );

        log.info("Sending BULK order: orderId={}", orderId);
        sendWithCallback(orderId, event);
    }

    // =========================================================================
    // Standard Order (murmur2 hash partitioning)
    // =========================================================================

    /**
     * Send a standard order that will be partitioned using murmur2 hash.
     * The partition is determined by hash(key) % numPartitions.
     *
     * @param customerId the customer placing the order
     * @param product    the product being ordered
     * @param quantity   the quantity
     * @param price      the total price
     */
    public void sendStandardOrder(String customerId, String product,
                                   int quantity, BigDecimal price) {
        String orderId = "order-" + UUID.randomUUID().toString();

        OrderEvent event = new OrderEvent(
                orderId, customerId, product, quantity, price,
                OrderEvent.OrderStatus.CREATED, LocalDateTime.now()
        );

        log.info("Sending STANDARD order: orderId={}", orderId);
        sendWithCallback(orderId, event);
    }

    // =========================================================================
    // Demo: Send all three types
    // =========================================================================

    /**
     * Send one of each type (priority, bulk, standard) for demonstration.
     * Check the logs to see which partition each message is routed to.
     */
    public void sendDemoOrders() {
        sendPriorityOrder("vip-customer", "Express Widget", 1,
                BigDecimal.valueOf(99.99));
        sendBulkOrder("warehouse-001", "Standard Widget", 1000,
                BigDecimal.valueOf(5000.00));
        sendStandardOrder("customer-42", "Regular Widget", 5,
                BigDecimal.valueOf(49.95));
    }

    // =========================================================================
    // Helper: Send with logging callback
    // =========================================================================

    /**
     * Internal helper that sends the record and logs the result.
     * Highlights the partition assignment from our custom partitioner.
     */
    private void sendWithCallback(String key, OrderEvent event) {
        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(topicName, key, event);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Custom partitioner send FAILED for key={}: {}",
                        key, exception.getMessage());
            } else {
                RecordMetadata metadata = result.getRecordMetadata();
                // Log the partition - this is the key output to verify
                // that our custom partitioner is routing correctly
                log.info("Custom partitioner send SUCCESS: key={} -> partition={}, offset={}",
                        key, metadata.partition(), metadata.offset());
            }
        });
    }
}
