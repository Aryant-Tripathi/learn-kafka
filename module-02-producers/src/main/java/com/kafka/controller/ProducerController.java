package com.kafka.controller;

import com.kafka.model.OrderEvent;
import com.kafka.producer.BasicProducer;
import com.kafka.producer.CustomPartitionerProducer;
import com.kafka.producer.JsonProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST Controller exposing endpoints to test all producer types.
 *
 * Endpoints:
 *
 *   POST /api/producer/basic/async
 *     Body: { "key": "my-key", "value": "my-message" }
 *     -> Sends a string message asynchronously
 *
 *   POST /api/producer/basic/sync
 *     Body: { "key": "my-key", "value": "my-message" }
 *     -> Sends a string message synchronously (waits for ack)
 *
 *   POST /api/producer/basic/with-headers
 *     Body: { "key": "k", "value": "v", "headerKey": "hk", "headerValue": "hv" }
 *     -> Sends with custom headers
 *
 *   POST /api/producer/json
 *     Body: OrderEvent JSON
 *     -> Sends an OrderEvent as JSON
 *
 *   POST /api/producer/json/sample?count=5
 *     -> Sends a batch of sample OrderEvents
 *
 *   POST /api/producer/partitioned/priority
 *     Body: { "customerId": "vip", "product": "Widget", "quantity": 1, "price": 99.99 }
 *     -> Sends a priority order (routed to partition 0)
 *
 *   POST /api/producer/partitioned/bulk
 *     -> Sends a bulk order (routed to last partition)
 *
 *   POST /api/producer/partitioned/standard
 *     -> Sends a standard order (murmur2 hash)
 *
 *   POST /api/producer/partitioned/demo
 *     -> Sends one of each type
 *
 *   GET /api/producer/dead-letters
 *     -> Returns list of failed messages
 *
 *   DELETE /api/producer/dead-letters
 *     -> Clears the dead letter list
 */
@RestController
@RequestMapping("/api/producer")
public class ProducerController {

    private static final Logger log = LoggerFactory.getLogger(ProducerController.class);

    private final BasicProducer basicProducer;
    private final JsonProducer jsonProducer;
    private final CustomPartitionerProducer customPartitionerProducer;

    public ProducerController(BasicProducer basicProducer,
                              JsonProducer jsonProducer,
                              CustomPartitionerProducer customPartitionerProducer) {
        this.basicProducer = basicProducer;
        this.jsonProducer = jsonProducer;
        this.customPartitionerProducer = customPartitionerProducer;
    }

    // =========================================================================
    // Basic Producer Endpoints
    // =========================================================================

    /**
     * Send a string message asynchronously (fire-and-forget from REST perspective).
     */
    @PostMapping("/basic/async")
    public ResponseEntity<Map<String, String>> sendAsync(@RequestBody Map<String, String> request) {
        String key = request.getOrDefault("key", null);
        String value = request.getOrDefault("value", "default-message");

        basicProducer.sendAsync(key, value);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("mode", "async");
        response.put("key", key);
        return ResponseEntity.accepted().body(response);
    }

    /**
     * Send a string message synchronously (waits for broker acknowledgment).
     */
    @PostMapping("/basic/sync")
    public ResponseEntity<Map<String, Object>> sendSync(@RequestBody Map<String, String> request) {
        String key = request.getOrDefault("key", null);
        String value = request.getOrDefault("value", "default-message");

        RecordMetadata metadata = basicProducer.sendSync(key, value);

        Map<String, Object> response = new HashMap<>();
        response.put("mode", "sync");
        response.put("key", key);

        if (metadata != null) {
            response.put("status", "success");
            response.put("topic", metadata.topic());
            response.put("partition", metadata.partition());
            response.put("offset", metadata.offset());
            response.put("timestamp", metadata.timestamp());
            return ResponseEntity.ok(response);
        } else {
            response.put("status", "failed");
            response.put("message", "Check dead-letters endpoint for details");
            return ResponseEntity.internalServerError().body(response);
        }
    }

    /**
     * Send a message with custom headers.
     */
    @PostMapping("/basic/with-headers")
    public ResponseEntity<Map<String, String>> sendWithHeaders(@RequestBody Map<String, String> request) {
        String key = request.getOrDefault("key", null);
        String value = request.getOrDefault("value", "default-message");
        String headerKey = request.getOrDefault("headerKey", "custom-header");
        String headerValue = request.getOrDefault("headerValue", "custom-value");

        basicProducer.sendWithHeaders(key, value, headerKey, headerValue);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("mode", "async-with-headers");
        return ResponseEntity.accepted().body(response);
    }

    // =========================================================================
    // JSON Producer Endpoints
    // =========================================================================

    /**
     * Send an OrderEvent as JSON.
     * Accepts an OrderEvent in the request body.
     */
    @PostMapping("/json")
    public ResponseEntity<Map<String, String>> sendJson(@RequestBody OrderEvent orderEvent) {
        // Fill in defaults if not provided
        if (orderEvent.getOrderId() == null) {
            orderEvent.setOrderId(UUID.randomUUID().toString());
        }
        if (orderEvent.getCreatedAt() == null) {
            orderEvent.setCreatedAt(LocalDateTime.now());
        }
        if (orderEvent.getStatus() == null) {
            orderEvent.setStatus(OrderEvent.OrderStatus.CREATED);
        }

        jsonProducer.sendOrderEvent(orderEvent);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("orderId", orderEvent.getOrderId());
        response.put("serialization", "json");
        return ResponseEntity.accepted().body(response);
    }

    /**
     * Send a batch of sample OrderEvents for testing.
     * Useful to see how messages distribute across partitions.
     */
    @PostMapping("/json/sample")
    public ResponseEntity<Map<String, Object>> sendSampleBatch(
            @RequestParam(defaultValue = "5") int count) {
        jsonProducer.sendSampleBatch(count);

        Map<String, Object> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("count", count);
        response.put("topic", "module02-json-topic");
        return ResponseEntity.accepted().body(response);
    }

    // =========================================================================
    // Custom Partitioner Endpoints
    // =========================================================================

    /**
     * Send a priority order (routed to partition 0 by CustomPartitioner).
     */
    @PostMapping("/partitioned/priority")
    public ResponseEntity<Map<String, String>> sendPriorityOrder(@RequestBody Map<String, Object> request) {
        String customerId = (String) request.getOrDefault("customerId", "vip-customer");
        String product = (String) request.getOrDefault("product", "Express Widget");
        int quantity = (Integer) request.getOrDefault("quantity", 1);
        BigDecimal price = new BigDecimal(request.getOrDefault("price", "99.99").toString());

        customPartitionerProducer.sendPriorityOrder(customerId, product, quantity, price);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("routing", "priority -> partition 0");
        return ResponseEntity.accepted().body(response);
    }

    /**
     * Send a bulk order (routed to last partition by CustomPartitioner).
     */
    @PostMapping("/partitioned/bulk")
    public ResponseEntity<Map<String, String>> sendBulkOrder(@RequestBody Map<String, Object> request) {
        String customerId = (String) request.getOrDefault("customerId", "warehouse-001");
        String product = (String) request.getOrDefault("product", "Standard Widget");
        int quantity = (Integer) request.getOrDefault("quantity", 1000);
        BigDecimal price = new BigDecimal(request.getOrDefault("price", "5000.00").toString());

        customPartitionerProducer.sendBulkOrder(customerId, product, quantity, price);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("routing", "bulk -> last partition");
        return ResponseEntity.accepted().body(response);
    }

    /**
     * Send a standard order (murmur2 hash partitioning by CustomPartitioner).
     */
    @PostMapping("/partitioned/standard")
    public ResponseEntity<Map<String, String>> sendStandardOrder(@RequestBody Map<String, Object> request) {
        String customerId = (String) request.getOrDefault("customerId", "customer-42");
        String product = (String) request.getOrDefault("product", "Regular Widget");
        int quantity = (Integer) request.getOrDefault("quantity", 5);
        BigDecimal price = new BigDecimal(request.getOrDefault("price", "49.95").toString());

        customPartitionerProducer.sendStandardOrder(customerId, product, quantity, price);

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("routing", "standard -> murmur2 hash");
        return ResponseEntity.accepted().body(response);
    }

    /**
     * Send one of each order type to demonstrate custom partitioning.
     * Check the application logs to see partition assignments.
     */
    @PostMapping("/partitioned/demo")
    public ResponseEntity<Map<String, String>> sendDemoOrders() {
        customPartitionerProducer.sendDemoOrders();

        Map<String, String> response = new HashMap<>();
        response.put("status", "submitted");
        response.put("message", "Sent 3 orders: priority (->P0), bulk (->last P), standard (->hash)");
        return ResponseEntity.accepted().body(response);
    }

    // =========================================================================
    // Dead Letter Endpoints
    // =========================================================================

    /**
     * Retrieve all messages that failed to send.
     */
    @GetMapping("/dead-letters")
    public ResponseEntity<Map<String, Object>> getDeadLetters() {
        List<String> deadLetters = basicProducer.getDeadLetters();

        Map<String, Object> response = new HashMap<>();
        response.put("count", deadLetters.size());
        response.put("deadLetters", deadLetters);
        return ResponseEntity.ok(response);
    }

    /**
     * Clear the dead letter list.
     */
    @DeleteMapping("/dead-letters")
    public ResponseEntity<Map<String, String>> clearDeadLetters() {
        basicProducer.clearDeadLetters();

        Map<String, String> response = new HashMap<>();
        response.put("status", "cleared");
        return ResponseEntity.ok(response);
    }
}
