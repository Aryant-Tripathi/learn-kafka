package com.kafka.schema.controller;

import com.kafka.schema.model.UserEvent;
import com.kafka.schema.producer.AvroProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * REST controller for producing UserEvent messages and managing schemas.
 *
 * Endpoints:
 * - POST /api/schema/events        - Send a single UserEvent
 * - POST /api/schema/events/batch   - Send multiple UserEvents
 * - GET  /api/schema/health         - Health check
 *
 * This controller accepts JSON payloads that map to the UserEvent POJO.
 * In a full Avro setup, the serialization to Avro binary format happens
 * transparently in the KafkaTemplate (via KafkaAvroSerializer).
 */
@RestController
@RequestMapping("/api/schema")
public class SchemaController {

    private static final Logger log = LoggerFactory.getLogger(SchemaController.class);

    private final AvroProducer producer;

    public SchemaController(AvroProducer producer) {
        this.producer = producer;
    }

    /**
     * Send a single UserEvent to Kafka.
     *
     * Example request:
     * POST /api/schema/events
     * {
     *   "userId": "user-123",
     *   "eventType": "PURCHASE",
     *   "timestamp": 1711648800000,
     *   "metadata": "from mobile app",
     *   "amount": 49.99,
     *   "tags": ["electronics", "sale"]
     * }
     *
     * @param event the UserEvent to send
     * @return success response with event details
     */
    @PostMapping("/events")
    public ResponseEntity<Map<String, Object>> sendEvent(@RequestBody UserEvent event) {
        log.info("Received event via REST: userId={}, type={}",
                event.getUserId(), event.getEventType());

        // Validate required fields
        if (event.getUserId() == null || event.getUserId().isEmpty()) {
            return ResponseEntity.badRequest().body(
                    Map.of("error", "userId is required")
            );
        }
        if (event.getEventType() == null || event.getEventType().isEmpty()) {
            return ResponseEntity.badRequest().body(
                    Map.of("error", "eventType is required")
            );
        }

        // Set timestamp if not provided
        if (event.getTimestamp() == 0) {
            event.setTimestamp(System.currentTimeMillis());
        }

        try {
            // Send the event asynchronously
            producer.sendEvent(event);

            Map<String, Object> response = new HashMap<>();
            response.put("status", "accepted");
            response.put("userId", event.getUserId());
            response.put("eventType", event.getEventType());
            response.put("timestamp", event.getTimestamp());

            return ResponseEntity.accepted().body(response);
        } catch (Exception e) {
            log.error("Failed to send event", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(
                    Map.of("error", "Failed to send event: " + e.getMessage())
            );
        }
    }

    /**
     * Send multiple UserEvents in a batch.
     *
     * Each event is sent independently (not transactionally).
     * For transactional batch sends, configure a transactional KafkaTemplate.
     *
     * @param events array of UserEvents to send
     * @return response with count of accepted events
     */
    @PostMapping("/events/batch")
    public ResponseEntity<Map<String, Object>> sendBatch(@RequestBody UserEvent[] events) {
        log.info("Received batch of {} events via REST", events.length);

        int accepted = 0;
        int failed = 0;

        for (UserEvent event : events) {
            try {
                if (event.getTimestamp() == 0) {
                    event.setTimestamp(System.currentTimeMillis());
                }
                producer.sendEvent(event);
                accepted++;
            } catch (Exception e) {
                log.error("Failed to send event for userId={}", event.getUserId(), e);
                failed++;
            }
        }

        Map<String, Object> response = new HashMap<>();
        response.put("total", events.length);
        response.put("accepted", accepted);
        response.put("failed", failed);

        return ResponseEntity.accepted().body(response);
    }

    /**
     * Health check endpoint.
     *
     * @return health status
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP"));
    }
}
