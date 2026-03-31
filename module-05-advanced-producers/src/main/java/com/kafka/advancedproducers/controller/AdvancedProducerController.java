package com.kafka.advancedproducers.controller;

import com.kafka.advancedproducers.producer.HeaderProducer;
import com.kafka.advancedproducers.producer.IdempotentProducer;
import com.kafka.advancedproducers.producer.TransactionalProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST controller for testing advanced producer patterns.
 *
 * Endpoints:
 * - POST /api/produce/idempotent          - Send via idempotent producer
 * - POST /api/produce/idempotent/batch    - Send a batch of messages
 * - POST /api/produce/transactional       - Send atomically to two topics
 * - POST /api/produce/transactional/abort - Demonstrate transaction abort
 * - POST /api/produce/with-headers        - Send with tracing headers
 * - POST /api/produce/with-custom-headers - Send with custom business headers
 */
@RestController
@RequestMapping("/api/produce")
public class AdvancedProducerController {

    private static final Logger log = LoggerFactory.getLogger(AdvancedProducerController.class);

    private final IdempotentProducer idempotentProducer;
    private final TransactionalProducer transactionalProducer;
    private final HeaderProducer headerProducer;

    public AdvancedProducerController(
            IdempotentProducer idempotentProducer,
            TransactionalProducer transactionalProducer,
            HeaderProducer headerProducer) {
        this.idempotentProducer = idempotentProducer;
        this.transactionalProducer = transactionalProducer;
        this.headerProducer = headerProducer;
    }

    /**
     * Send a single message using the idempotent producer.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/idempotent \
     *     -H "Content-Type: application/json" \
     *     -d '{"key": "order-123", "value": "Order data here"}'
     */
    @PostMapping("/idempotent")
    public ResponseEntity<Map<String, String>> sendIdempotent(
            @RequestBody Map<String, String> request) {

        String key = request.getOrDefault("key", "default-key");
        String value = request.getOrDefault("value", "default-value");

        idempotentProducer.send(key, value);

        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "producer", "idempotent",
                "key", key
        ));
    }

    /**
     * Send a batch of messages to demonstrate batching behavior.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/idempotent/batch \
     *     -H "Content-Type: application/json" \
     *     -d '{"key": "batch", "value": "data", "count": 1000}'
     */
    @PostMapping("/idempotent/batch")
    public ResponseEntity<Map<String, Object>> sendBatch(
            @RequestBody Map<String, Object> request) {

        String key = (String) request.getOrDefault("key", "batch");
        String value = (String) request.getOrDefault("value", "data");
        int count = (int) request.getOrDefault("count", 100);

        long start = System.currentTimeMillis();
        idempotentProducer.sendBatch(key, value, count);
        long elapsed = System.currentTimeMillis() - start;

        return ResponseEntity.ok(Map.of(
                "status", "batch_queued",
                "count", count,
                "elapsed_ms", elapsed
        ));
    }

    /**
     * Send messages atomically to two topics using a transactional producer.
     *
     * Both the order and notification are committed together.
     * If either fails, neither is visible to read_committed consumers.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/transactional \
     *     -H "Content-Type: application/json" \
     *     -d '{"orderId": "ORD-001", "orderData": "{...}", "notification": "Order placed"}'
     */
    @PostMapping("/transactional")
    public ResponseEntity<Map<String, Object>> sendTransactional(
            @RequestBody Map<String, String> request) {

        String orderId = request.getOrDefault("orderId", "ORD-000");
        String orderData = request.getOrDefault("orderData", "{}");
        String notification = request.getOrDefault("notification", "New order");

        boolean committed = transactionalProducer.sendAtomically(orderId, orderData, notification);

        return ResponseEntity.ok(Map.of(
                "status", committed ? "committed" : "aborted",
                "orderId", orderId,
                "producer", "transactional"
        ));
    }

    /**
     * Demonstrate transaction abort: sends to orders topic but then fails,
     * causing the entire transaction to roll back.
     *
     * Verify by consuming orders-topic with read_committed -- no messages should appear.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/transactional/abort \
     *     -H "Content-Type: application/json" \
     *     -d '{"orderId": "ORD-FAIL", "orderData": "This should not be visible"}'
     */
    @PostMapping("/transactional/abort")
    public ResponseEntity<Map<String, String>> sendTransactionalAbort(
            @RequestBody Map<String, String> request) {

        String orderId = request.getOrDefault("orderId", "ORD-FAIL");
        String orderData = request.getOrDefault("orderData", "{}");

        transactionalProducer.sendWithAbort(orderId, orderData);

        return ResponseEntity.ok(Map.of(
                "status", "aborted",
                "orderId", orderId,
                "note", "Message was written but transaction was aborted. Not visible to read_committed consumers."
        ));
    }

    /**
     * Send a message with standard tracing headers.
     *
     * A correlation-id is automatically generated and attached as a header.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/with-headers \
     *     -H "Content-Type: application/json" \
     *     -d '{"key": "event-1", "value": "{\"type\": \"ORDER_CREATED\"}"}'
     */
    @PostMapping("/with-headers")
    public ResponseEntity<Map<String, String>> sendWithHeaders(
            @RequestBody Map<String, String> request) {

        String key = request.getOrDefault("key", "default-key");
        String value = request.getOrDefault("value", "{}");

        headerProducer.sendWithTracingHeaders(key, value);

        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "producer", "header-producer",
                "key", key
        ));
    }

    /**
     * Send a message with custom business headers.
     *
     * Example:
     *   curl -X POST http://localhost:8085/api/produce/with-custom-headers \
     *     -H "Content-Type: application/json" \
     *     -d '{"key": "evt-1", "value": "{}", "eventType": "ORDER_CREATED", "schemaVersion": "v2", "priority": "HIGH"}'
     */
    @PostMapping("/with-custom-headers")
    public ResponseEntity<Map<String, String>> sendWithCustomHeaders(
            @RequestBody Map<String, String> request) {

        String key = request.getOrDefault("key", "default-key");
        String value = request.getOrDefault("value", "{}");
        String eventType = request.getOrDefault("eventType", "UNKNOWN");
        String schemaVersion = request.getOrDefault("schemaVersion", "v1");
        String priority = request.getOrDefault("priority", "NORMAL");

        headerProducer.sendWithCustomHeaders(key, value, eventType, schemaVersion, priority);

        return ResponseEntity.ok(Map.of(
                "status", "sent",
                "producer", "header-producer",
                "eventType", eventType,
                "schemaVersion", schemaVersion
        ));
    }
}
