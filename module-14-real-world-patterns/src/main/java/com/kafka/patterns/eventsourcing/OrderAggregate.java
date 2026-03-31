package com.kafka.patterns.eventsourcing;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Order Aggregate - Rebuilds current state from a sequence of events.
 *
 * In Event Sourcing, the aggregate is NOT stored directly in a database.
 * Instead, it is reconstructed by "replaying" all events for the entity
 * in order. This is known as the "left fold" pattern:
 *
 *   currentState = events.stream().reduce(emptyState, (state, event) -> apply(state, event))
 *
 * AGGREGATE STATE:
 * - orderId:        The order identifier
 * - customerId:     The customer who placed the order
 * - items:          List of items in the order
 * - totalAmount:    Total order value
 * - status:         Current order status (CREATED -> PAID -> SHIPPED or CANCELLED)
 * - paymentId:      Payment transaction ID (set when paid)
 * - trackingNumber: Shipment tracking (set when shipped)
 * - version:        Current version (number of events applied)
 *
 * EVENT APPLICATION:
 * Each event type has a corresponding "apply" method that modifies the
 * aggregate state. Events are applied in strict order (by version).
 *
 * IMPORTANT: The apply methods must be DETERMINISTIC. Given the same
 * sequence of events, the aggregate must always arrive at the same state.
 * No external calls, no randomness, no current-time dependencies in apply methods.
 */
public class OrderAggregate {

    private static final Logger log = LoggerFactory.getLogger(OrderAggregate.class);

    // --- Aggregate State ---
    private String orderId;
    private String customerId;
    private List<Map<String, Object>> items;
    private double totalAmount;
    private String status;
    private String paymentId;
    private String trackingNumber;
    private String cancellationReason;
    private int version;

    /**
     * Creates an empty aggregate. State is built by applying events.
     */
    public OrderAggregate() {
        this.items = new ArrayList<>();
        this.status = "INITIAL";
        this.version = 0;
    }

    /**
     * Rebuilds an aggregate from a list of events.
     *
     * This is the core of event sourcing: take an empty aggregate
     * and apply each event in sequence to arrive at the current state.
     *
     * @param events List of events to apply, in order
     * @return The reconstructed aggregate with current state
     */
    public static OrderAggregate fromEvents(List<OrderEvent> events) {
        OrderAggregate aggregate = new OrderAggregate();
        for (OrderEvent event : events) {
            aggregate.apply(event);
        }
        return aggregate;
    }

    /**
     * Applies a single event to the aggregate, modifying its state.
     *
     * This method dispatches to the appropriate handler based on the
     * event type. Each handler modifies only the fields relevant to
     * that event type.
     *
     * @param event The event to apply
     * @throws IllegalArgumentException if the event type is unknown
     */
    public void apply(OrderEvent event) {
        log.debug("Applying event: type={}, version={}", event.getEventType(), event.getVersion());

        switch (event.getEventType()) {
            case "OrderCreated":
                applyOrderCreated(event);
                break;
            case "PaymentReceived":
                applyPaymentReceived(event);
                break;
            case "OrderShipped":
                applyOrderShipped(event);
                break;
            case "OrderCancelled":
                applyOrderCancelled(event);
                break;
            default:
                log.warn("Unknown event type: {}. Skipping.", event.getEventType());
        }

        // Update the aggregate version to match the latest event
        this.version = event.getVersion();
    }

    /**
     * Handles the OrderCreated event.
     * Sets the initial state of the order: customer, items, total, and status.
     */
    private void applyOrderCreated(OrderEvent event) {
        this.orderId = event.getAggregateId();
        this.customerId = event.getCustomerId();
        this.items = event.getItems() != null ? event.getItems() : new ArrayList<>();
        this.totalAmount = event.getTotalAmount();
        this.status = "CREATED";

        log.info("Order created: orderId={}, customerId={}, total={}",
                orderId, customerId, totalAmount);
    }

    /**
     * Handles the PaymentReceived event.
     * Records the payment and transitions the order to PAID status.
     */
    private void applyPaymentReceived(OrderEvent event) {
        this.paymentId = event.getPaymentId();
        this.status = "PAID";

        log.info("Payment received: orderId={}, paymentId={}, amount={}",
                orderId, paymentId, event.getPaymentAmount());
    }

    /**
     * Handles the OrderShipped event.
     * Records the tracking number and transitions to SHIPPED status.
     */
    private void applyOrderShipped(OrderEvent event) {
        this.trackingNumber = event.getTrackingNumber();
        this.status = "SHIPPED";

        log.info("Order shipped: orderId={}, trackingNumber={}",
                orderId, trackingNumber);
    }

    /**
     * Handles the OrderCancelled event.
     * Records the cancellation reason and transitions to CANCELLED status.
     * CANCELLED is a terminal state -- no further events should be applied.
     */
    private void applyOrderCancelled(OrderEvent event) {
        this.cancellationReason = event.getCancellationReason();
        this.status = "CANCELLED";

        log.info("Order cancelled: orderId={}, reason={}",
                orderId, cancellationReason);
    }

    // --- Getters ---

    public String getOrderId() {
        return orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public List<Map<String, Object>> getItems() {
        return items;
    }

    public double getTotalAmount() {
        return totalAmount;
    }

    public String getStatus() {
        return status;
    }

    public String getPaymentId() {
        return paymentId;
    }

    public String getTrackingNumber() {
        return trackingNumber;
    }

    public String getCancellationReason() {
        return cancellationReason;
    }

    public int getVersion() {
        return version;
    }

    @Override
    public String toString() {
        return String.format(
                "OrderAggregate{orderId='%s', customerId='%s', status='%s', " +
                        "totalAmount=%.2f, version=%d, paymentId='%s', trackingNumber='%s'}",
                orderId, customerId, status, totalAmount, version, paymentId, trackingNumber);
    }
}
