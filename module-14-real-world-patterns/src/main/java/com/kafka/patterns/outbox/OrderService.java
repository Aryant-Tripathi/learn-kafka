package com.kafka.patterns.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

/**
 * Order Service demonstrating the Outbox Pattern.
 *
 * THE DUAL WRITE PROBLEM:
 * When creating an order, we need to:
 * 1. Save the order to our database
 * 2. Publish an event to Kafka so other services know about the order
 *
 * WITHOUT the outbox pattern, these are two separate operations:
 *   orderRepository.save(order);     // Step 1: DB write
 *   kafkaTemplate.send(event);       // Step 2: Kafka publish
 *
 * If the application crashes between step 1 and step 2, the order exists
 * in the database but no event is published. Other services never learn
 * about the order. This is the DUAL WRITE PROBLEM.
 *
 * WITH the outbox pattern, both operations happen in ONE database transaction:
 *   @Transactional
 *   void createOrder() {
 *       orderRepository.save(order);           // Business write
 *       outboxRepository.save(outboxEvent);    // Outbox write (same tx!)
 *   }
 *
 * The OutboxPublisher later reads the outbox event and publishes to Kafka.
 * If the transaction fails, BOTH writes are rolled back. If it succeeds,
 * the outbox event WILL eventually be published to Kafka.
 *
 * NOTE: In this simplified example, we use the outbox_events table itself
 * to store the "order" data (since we're focusing on the pattern, not on
 * building a full order management system). In production, you would have
 * a separate orders table and the outbox table.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Creates an order and writes an outbox event in the same transaction.
     *
     * The @Transactional annotation ensures that:
     * - If the outbox write fails, the order write is rolled back
     * - If the order write fails, the outbox write is rolled back
     * - Both succeed or both fail -- atomicity guaranteed by the database
     *
     * After this method returns successfully:
     * - The order exists in the database
     * - An outbox event exists in the outbox_events table (published=false)
     * - The OutboxPublisher will pick up the event within ~100ms and publish to Kafka
     *
     * @param customerId  The customer placing the order
     * @param productName The product being ordered
     * @param amount      The order amount
     * @return The generated order ID
     */
    @Transactional
    public String createOrder(String customerId, String productName, double amount) {
        // Generate a unique order ID
        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();

        log.info("Creating order: orderId={}, customerId={}, product={}, amount={}",
                orderId, customerId, productName, amount);

        // In a real application, you would save to an orders table here:
        // Order order = new Order(orderId, customerId, productName, amount);
        // orderRepository.save(order);

        // Create the event payload (what will be published to Kafka)
        String payload;
        try {
            payload = objectMapper.writeValueAsString(Map.of(
                    "orderId", orderId,
                    "customerId", customerId,
                    "productName", productName,
                    "amount", amount,
                    "status", "CREATED"
            ));
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize order event", e);
        }

        // Write the outbox event in the SAME transaction as the order
        // This is the key to the outbox pattern!
        OutboxEvent outboxEvent = new OutboxEvent(
                "Order",        // aggregateType: determines the Kafka topic
                orderId,        // aggregateId: used as Kafka message key
                "OrderCreated", // eventType: included in the event for consumers
                payload         // payload: the full event data as JSON
        );

        outboxRepository.save(outboxEvent);

        log.info("Order created with outbox event: orderId={}, outboxEventId={}",
                orderId, outboxEvent.getId());

        // At this point:
        // - The order is saved to DB (or would be in production)
        // - The outbox event is saved to DB (published=false)
        // - Both in the SAME transaction
        // - The OutboxPublisher will publish to Kafka within ~100ms

        return orderId;
    }
}
