package com.kafka.fundamentals.controller;

import com.kafka.fundamentals.producer.SimpleProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * KafkaController - REST endpoints for testing Kafka producer
 *
 * This controller provides HTTP endpoints that trigger message
 * production, making it easy to test the Kafka setup using
 * curl, Postman, or a browser.
 *
 * Endpoints:
 *   POST /api/kafka/send?message=Hello         -- Send async (no key)
 *   POST /api/kafka/send-with-key?key=k&message=v -- Send with a key
 *   POST /api/kafka/send-sync?message=Hello     -- Send synchronously
 *
 * Base URL: http://localhost:8081
 *
 * Test with curl:
 *   curl -X POST "http://localhost:8081/api/kafka/send?message=Hello%20Kafka"
 */
@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

    private final SimpleProducer producer;

    /**
     * Constructor injection of the SimpleProducer service.
     * Spring automatically injects the bean created by component scanning.
     */
    public KafkaController(SimpleProducer producer) {
        this.producer = producer;
    }

    /**
     * Send a message asynchronously (fire-and-forget).
     *
     * The HTTP response returns immediately. The actual Kafka send
     * happens in the background. Check the application logs to see
     * the producer and consumer output.
     *
     * Example:
     *   curl -X POST "http://localhost:8081/api/kafka/send?message=Hello"
     *
     * @param message The message to send (passed as a query parameter)
     * @return A confirmation that the send was initiated
     */
    @PostMapping("/send")
    public ResponseEntity<Map<String, String>> sendMessage(
            @RequestParam String message) {

        producer.sendAsync(message);

        // Return immediately -- the message is sent asynchronously
        return ResponseEntity.ok(Map.of(
                "status", "Message sent asynchronously",
                "message", message,
                "topic", "fundamentals-topic"
        ));
    }

    /**
     * Send a message with a key.
     *
     * The key determines which partition the message is routed to.
     * Messages with the same key always go to the same partition,
     * guaranteeing ordering per key.
     *
     * Example:
     *   curl -X POST "http://localhost:8081/api/kafka/send-with-key?key=user-1&message=logged-in"
     *
     * @param key     The message key (controls partition assignment)
     * @param message The message payload
     * @return A confirmation that the send was initiated
     */
    @PostMapping("/send-with-key")
    public ResponseEntity<Map<String, String>> sendWithKey(
            @RequestParam String key,
            @RequestParam String message) {

        producer.sendWithKey(key, message);

        return ResponseEntity.ok(Map.of(
                "status", "Message sent with key",
                "key", key,
                "message", message,
                "topic", "fundamentals-topic"
        ));
    }

    /**
     * Send a message synchronously (blocking).
     *
     * This endpoint blocks until the Kafka broker acknowledges the
     * message. The response includes the exact partition and offset
     * where the message was stored.
     *
     * This is useful when you need to guarantee the message was
     * persisted before returning a response to the client.
     *
     * Example:
     *   curl -X POST "http://localhost:8081/api/kafka/send-sync?message=Important"
     *
     * @param message The message to send
     * @return The partition and offset where the message was stored
     */
    @PostMapping("/send-sync")
    public ResponseEntity<Map<String, Object>> sendSync(
            @RequestParam String message) {

        try {
            SendResult<String, String> result = producer.sendSync(message);

            return ResponseEntity.ok(Map.of(
                    "status", "Message sent successfully (sync)",
                    "message", message,
                    "topic", result.getRecordMetadata().topic(),
                    "partition", result.getRecordMetadata().partition(),
                    "offset", result.getRecordMetadata().offset()
            ));
        } catch (Exception e) {
            // If the synchronous send fails (broker down, timeout, etc.),
            // return an error response with details
            return ResponseEntity.internalServerError().body(Map.of(
                    "status", "Failed to send message",
                    "error", e.getMessage()
            ));
        }
    }
}
