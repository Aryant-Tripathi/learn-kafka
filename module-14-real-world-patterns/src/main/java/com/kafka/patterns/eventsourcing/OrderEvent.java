package com.kafka.patterns.eventsourcing;

import java.util.List;
import java.util.Map;

/**
 * Concrete event types for the Order aggregate.
 *
 * Each event captures ONLY the data that changed -- not the full entity state.
 * This is a fundamental principle of event sourcing: events are deltas, not snapshots.
 *
 * EVENT TYPES:
 *
 * 1. OrderCreatedEvent
 *    - Published when a new order is placed
 *    - Contains: customerId, items (product, quantity, price), totalAmount
 *    - Transitions aggregate state to: CREATED
 *
 * 2. PaymentReceivedEvent
 *    - Published when payment is successfully processed
 *    - Contains: paymentId, amount
 *    - Transitions aggregate state to: PAID
 *
 * 3. OrderShippedEvent
 *    - Published when the order is shipped
 *    - Contains: trackingNumber
 *    - Transitions aggregate state to: SHIPPED
 *
 * 4. OrderCancelledEvent
 *    - Published when the order is cancelled
 *    - Contains: reason for cancellation
 *    - Transitions aggregate state to: CANCELLED
 *
 * NOTE: In a production system, each event type would typically be a separate
 * class file with proper Avro/Protobuf schema for evolution support. We use
 * a single file here for simplicity.
 */
public class OrderEvent extends Event {

    // ---------- Additional fields for specific event types ----------

    // Used by OrderCreatedEvent
    private String customerId;
    private List<Map<String, Object>> items;
    private double totalAmount;

    // Used by PaymentReceivedEvent
    private String paymentId;
    private double paymentAmount;

    // Used by OrderShippedEvent
    private String trackingNumber;

    // Used by OrderCancelledEvent
    private String cancellationReason;

    // Default constructor for Jackson deserialization
    public OrderEvent() {
    }

    // --- Factory methods for creating specific event types ---

    /**
     * Creates an OrderCreated event.
     *
     * This is typically the first event in an order's lifecycle.
     * After this event, the aggregate state is CREATED with the given items and total.
     *
     * @param aggregateId The order ID (e.g., "ORD-12345")
     * @param version     The event version (should be 1 for creation)
     * @param customerId  The customer placing the order
     * @param items       List of order items (productId, quantity, price)
     * @param totalAmount The total order amount
     * @return A new OrderCreatedEvent
     */
    public static OrderEvent orderCreated(String aggregateId, int version,
                                          String customerId, List<Map<String, Object>> items,
                                          double totalAmount) {
        OrderEvent event = new OrderEvent();
        event.setAggregateId(aggregateId);
        event.setEventType("OrderCreated");
        event.setVersion(version);
        event.setCustomerId(customerId);
        event.setItems(items);
        event.setTotalAmount(totalAmount);
        // eventId and timestamp are set in the Event constructor
        // but since we're using the default constructor, set them manually
        event.setEventId(java.util.UUID.randomUUID().toString());
        event.setTimestamp(java.time.Instant.now());
        return event;
    }

    /**
     * Creates a PaymentReceived event.
     *
     * Published after the payment service confirms successful payment.
     * After this event, the aggregate state transitions to PAID.
     *
     * @param aggregateId   The order ID
     * @param version       The event version
     * @param paymentId     The payment transaction ID
     * @param paymentAmount The amount paid
     * @return A new PaymentReceivedEvent
     */
    public static OrderEvent paymentReceived(String aggregateId, int version,
                                             String paymentId, double paymentAmount) {
        OrderEvent event = new OrderEvent();
        event.setAggregateId(aggregateId);
        event.setEventType("PaymentReceived");
        event.setVersion(version);
        event.setPaymentId(paymentId);
        event.setPaymentAmount(paymentAmount);
        event.setEventId(java.util.UUID.randomUUID().toString());
        event.setTimestamp(java.time.Instant.now());
        return event;
    }

    /**
     * Creates an OrderShipped event.
     *
     * Published when the warehouse ships the order.
     * After this event, the aggregate state transitions to SHIPPED.
     *
     * @param aggregateId    The order ID
     * @param version        The event version
     * @param trackingNumber The shipment tracking number
     * @return A new OrderShippedEvent
     */
    public static OrderEvent orderShipped(String aggregateId, int version,
                                          String trackingNumber) {
        OrderEvent event = new OrderEvent();
        event.setAggregateId(aggregateId);
        event.setEventType("OrderShipped");
        event.setVersion(version);
        event.setTrackingNumber(trackingNumber);
        event.setEventId(java.util.UUID.randomUUID().toString());
        event.setTimestamp(java.time.Instant.now());
        return event;
    }

    /**
     * Creates an OrderCancelled event.
     *
     * Published when an order is cancelled (by customer or system).
     * After this event, the aggregate state transitions to CANCELLED.
     * This is a terminal state -- no further events should be applied.
     *
     * @param aggregateId        The order ID
     * @param version            The event version
     * @param cancellationReason Why the order was cancelled
     * @return A new OrderCancelledEvent
     */
    public static OrderEvent orderCancelled(String aggregateId, int version,
                                            String cancellationReason) {
        OrderEvent event = new OrderEvent();
        event.setAggregateId(aggregateId);
        event.setEventType("OrderCancelled");
        event.setVersion(version);
        event.setCancellationReason(cancellationReason);
        event.setEventId(java.util.UUID.randomUUID().toString());
        event.setTimestamp(java.time.Instant.now());
        return event;
    }

    // --- Getters and Setters ---

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public List<Map<String, Object>> getItems() {
        return items;
    }

    public void setItems(List<Map<String, Object>> items) {
        this.items = items;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(double totalAmount) {
        this.totalAmount = totalAmount;
    }

    public String getPaymentId() {
        return paymentId;
    }

    public void setPaymentId(String paymentId) {
        this.paymentId = paymentId;
    }

    public double getPaymentAmount() {
        return paymentAmount;
    }

    public void setPaymentAmount(double paymentAmount) {
        this.paymentAmount = paymentAmount;
    }

    public String getTrackingNumber() {
        return trackingNumber;
    }

    public void setTrackingNumber(String trackingNumber) {
        this.trackingNumber = trackingNumber;
    }

    public String getCancellationReason() {
        return cancellationReason;
    }

    public void setCancellationReason(String cancellationReason) {
        this.cancellationReason = cancellationReason;
    }
}
