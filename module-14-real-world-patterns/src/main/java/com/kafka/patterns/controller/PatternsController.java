package com.kafka.patterns.controller;

import com.kafka.patterns.eventsourcing.EventStore;
import com.kafka.patterns.eventsourcing.OrderAggregate;
import com.kafka.patterns.eventsourcing.OrderEvent;
import com.kafka.patterns.outbox.OrderService;
import com.kafka.patterns.saga.SagaOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST Controller exposing endpoints to demonstrate the three patterns.
 *
 * ENDPOINTS:
 *
 * Event Sourcing:
 *   POST /api/patterns/event-sourcing/orders           - Create an order (append OrderCreated event)
 *   POST /api/patterns/event-sourcing/orders/{id}/pay  - Record payment (append PaymentReceived event)
 *   POST /api/patterns/event-sourcing/orders/{id}/ship - Ship order (append OrderShipped event)
 *   GET  /api/patterns/event-sourcing/orders/{id}      - Load aggregate (replay all events)
 *
 * Outbox Pattern:
 *   POST /api/patterns/outbox/orders                   - Create order via outbox pattern
 *
 * Saga:
 *   POST /api/patterns/saga/orders                     - Execute order saga
 *
 * All endpoints return JSON responses suitable for testing with curl or Postman.
 */
@RestController
@RequestMapping("/api/patterns")
public class PatternsController {

    private static final Logger log = LoggerFactory.getLogger(PatternsController.class);

    private final EventStore eventStore;
    private final OrderService orderService;
    private final SagaOrchestrator sagaOrchestrator;

    public PatternsController(EventStore eventStore,
                              OrderService orderService,
                              SagaOrchestrator sagaOrchestrator) {
        this.eventStore = eventStore;
        this.orderService = orderService;
        this.sagaOrchestrator = sagaOrchestrator;
    }

    // ============================================================
    // EVENT SOURCING ENDPOINTS
    // ============================================================

    /**
     * Creates a new order by appending an OrderCreated event to the event store.
     *
     * This is the starting point for an event-sourced order. The event is
     * published to Kafka (the event store). The order's current state can
     * be retrieved by replaying all events via the GET endpoint.
     *
     * Example:
     *   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders \
     *     -H "Content-Type: application/json" \
     *     -d '{"customerId": "CUST-1", "items": [{"productId": "P1", "quantity": 2, "price": 29.99}]}'
     */
    @PostMapping("/event-sourcing/orders")
    public ResponseEntity<Map<String, Object>> createEventSourcedOrder(
            @RequestBody Map<String, Object> request) {

        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String customerId = (String) request.getOrDefault("customerId", "UNKNOWN");

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> items = (List<Map<String, Object>>) request.get("items");

        // Calculate total from items
        double total = 0;
        if (items != null) {
            for (Map<String, Object> item : items) {
                double price = item.get("price") instanceof Number ?
                        ((Number) item.get("price")).doubleValue() : 0;
                int quantity = item.get("quantity") instanceof Number ?
                        ((Number) item.get("quantity")).intValue() : 1;
                total += price * quantity;
            }
        }

        // Create and append the event to the event store
        OrderEvent event = OrderEvent.orderCreated(orderId, 1, customerId, items, total);
        eventStore.appendEvent(event);

        log.info("Event sourced order created: orderId={}", orderId);

        return ResponseEntity.ok(Map.of(
                "orderId", orderId,
                "eventType", "OrderCreated",
                "version", 1,
                "message", "Order created. Event appended to store."
        ));
    }

    /**
     * Records a payment for an event-sourced order.
     *
     * Appends a PaymentReceived event. The order's status will transition
     * to PAID when the aggregate is rebuilt.
     *
     * Example:
     *   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders/ORD-ABC12345/pay \
     *     -H "Content-Type: application/json" \
     *     -d '{"paymentId": "PAY-001", "amount": 59.98}'
     */
    @PostMapping("/event-sourcing/orders/{orderId}/pay")
    public ResponseEntity<Map<String, Object>> recordPayment(
            @PathVariable String orderId,
            @RequestBody Map<String, Object> request) {

        String paymentId = (String) request.getOrDefault("paymentId",
                "PAY-" + UUID.randomUUID().toString().substring(0, 6));
        double amount = request.get("amount") instanceof Number ?
                ((Number) request.get("amount")).doubleValue() : 0;

        // Load existing events to determine the next version number
        List<OrderEvent> existingEvents = eventStore.loadEvents(orderId);
        int nextVersion = existingEvents.size() + 1;

        // Append the payment event
        OrderEvent event = OrderEvent.paymentReceived(orderId, nextVersion, paymentId, amount);
        eventStore.appendEvent(event);

        log.info("Payment recorded for order: orderId={}, paymentId={}", orderId, paymentId);

        return ResponseEntity.ok(Map.of(
                "orderId", orderId,
                "eventType", "PaymentReceived",
                "version", nextVersion,
                "paymentId", paymentId,
                "message", "Payment recorded. Event appended to store."
        ));
    }

    /**
     * Records shipment for an event-sourced order.
     *
     * Appends an OrderShipped event. The order's status will transition
     * to SHIPPED when the aggregate is rebuilt.
     *
     * Example:
     *   curl -X POST http://localhost:8080/api/patterns/event-sourcing/orders/ORD-ABC12345/ship \
     *     -H "Content-Type: application/json" \
     *     -d '{"trackingNumber": "TRK-999"}'
     */
    @PostMapping("/event-sourcing/orders/{orderId}/ship")
    public ResponseEntity<Map<String, Object>> shipOrder(
            @PathVariable String orderId,
            @RequestBody Map<String, Object> request) {

        String trackingNumber = (String) request.getOrDefault("trackingNumber",
                "TRK-" + UUID.randomUUID().toString().substring(0, 6));

        // Load existing events to determine the next version number
        List<OrderEvent> existingEvents = eventStore.loadEvents(orderId);
        int nextVersion = existingEvents.size() + 1;

        // Append the shipment event
        OrderEvent event = OrderEvent.orderShipped(orderId, nextVersion, trackingNumber);
        eventStore.appendEvent(event);

        log.info("Order shipped: orderId={}, trackingNumber={}", orderId, trackingNumber);

        return ResponseEntity.ok(Map.of(
                "orderId", orderId,
                "eventType", "OrderShipped",
                "version", nextVersion,
                "trackingNumber", trackingNumber,
                "message", "Order shipped. Event appended to store."
        ));
    }

    /**
     * Loads the current state of an order by replaying all events.
     *
     * This demonstrates the core of event sourcing: the current state is
     * not stored anywhere -- it is DERIVED by reading all events for the
     * order and applying them in sequence.
     *
     * Example:
     *   curl http://localhost:8080/api/patterns/event-sourcing/orders/ORD-ABC12345
     */
    @GetMapping("/event-sourcing/orders/{orderId}")
    public ResponseEntity<?> getEventSourcedOrder(@PathVariable String orderId) {

        log.info("Loading event-sourced order: orderId={}", orderId);

        // Load all events for this order from the event store (Kafka)
        List<OrderEvent> events = eventStore.loadEvents(orderId);

        if (events.isEmpty()) {
            return ResponseEntity.notFound().build();
        }

        // Rebuild the aggregate by applying all events in order
        OrderAggregate aggregate = OrderAggregate.fromEvents(events);

        log.info("Order aggregate rebuilt: {}", aggregate);

        return ResponseEntity.ok(Map.of(
                "orderId", aggregate.getOrderId(),
                "customerId", aggregate.getCustomerId() != null ? aggregate.getCustomerId() : "",
                "status", aggregate.getStatus(),
                "totalAmount", aggregate.getTotalAmount(),
                "version", aggregate.getVersion(),
                "paymentId", aggregate.getPaymentId() != null ? aggregate.getPaymentId() : "",
                "trackingNumber", aggregate.getTrackingNumber() != null ? aggregate.getTrackingNumber() : "",
                "eventsApplied", events.size()
        ));
    }

    // ============================================================
    // OUTBOX PATTERN ENDPOINTS
    // ============================================================

    /**
     * Creates an order using the Outbox Pattern.
     *
     * The order and the outbox event are written in the same database
     * transaction. The OutboxPublisher will later pick up the event
     * and publish it to Kafka.
     *
     * Example:
     *   curl -X POST http://localhost:8080/api/patterns/outbox/orders \
     *     -H "Content-Type: application/json" \
     *     -d '{"customerId": "CUST-1", "productName": "Widget", "amount": 59.98}'
     */
    @PostMapping("/outbox/orders")
    public ResponseEntity<Map<String, Object>> createOutboxOrder(
            @RequestBody Map<String, Object> request) {

        String customerId = (String) request.getOrDefault("customerId", "UNKNOWN");
        String productName = (String) request.getOrDefault("productName", "Unknown Product");
        double amount = request.get("amount") instanceof Number ?
                ((Number) request.get("amount")).doubleValue() : 0;

        // This method writes to both the orders table and the outbox table
        // in a single database transaction
        String orderId = orderService.createOrder(customerId, productName, amount);

        return ResponseEntity.ok(Map.of(
                "orderId", orderId,
                "pattern", "Outbox",
                "message", "Order created. Outbox event will be published to Kafka within ~100ms."
        ));
    }

    // ============================================================
    // SAGA PATTERN ENDPOINTS
    // ============================================================

    /**
     * Executes an order saga (CreateOrder -> ProcessPayment -> ReserveInventory).
     *
     * To see the happy path, use a positive amount.
     * To see compensation (rollback), use a negative amount.
     *
     * Example (success):
     *   curl -X POST http://localhost:8080/api/patterns/saga/orders \
     *     -H "Content-Type: application/json" \
     *     -d '{"orderId": "ORD-1", "amount": 59.98}'
     *
     * Example (failure + compensation):
     *   curl -X POST http://localhost:8080/api/patterns/saga/orders \
     *     -H "Content-Type: application/json" \
     *     -d '{"orderId": "ORD-2", "amount": -1}'
     */
    @PostMapping("/saga/orders")
    public ResponseEntity<Map<String, Object>> executeSaga(
            @RequestBody Map<String, Object> request) {

        String orderId = (String) request.getOrDefault("orderId",
                "ORD-" + UUID.randomUUID().toString().substring(0, 8));
        double amount = request.get("amount") instanceof Number ?
                ((Number) request.get("amount")).doubleValue() : 0;

        // Execute the saga -- the orchestrator handles step execution and compensation
        Map<String, Object> result = sagaOrchestrator.executeSaga(orderId, amount);

        return ResponseEntity.ok(result);
    }
}
