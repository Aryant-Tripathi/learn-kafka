package com.kafka.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

/**
 * =============================================================================
 * ConsumerController - REST Endpoints for Testing Consumer Features
 * =============================================================================
 *
 * This controller provides endpoints to:
 *   1. Produce test messages to various topics (trigger consumer processing)
 *   2. Pause/resume consumer listeners (test rebalancing behavior)
 *   3. Inspect consumer group state
 *
 * NOTE: In production, consumers and producers are typically in separate services.
 * Here we combine them for educational convenience -- you can produce a message
 * via REST and immediately see the consumer process it in the logs.
 *
 * ENDPOINTS:
 *
 *   POST /api/consumers/basic/send?message=hello
 *     -> Sends a message to the basic topic
 *
 *   POST /api/consumers/batch/send?count=100
 *     -> Sends multiple messages to the batch topic
 *
 *   POST /api/consumers/manual/send?message=hello
 *     -> Sends a message to the manual-ack topic
 *
 *   POST /api/consumers/group-demo/send?count=20
 *     -> Sends messages to the group-demo topic (observe partition distribution)
 *
 *   POST /api/consumers/error/send?message=ERROR
 *     -> Sends a message that will trigger error handling + DLT
 *
 *   POST /api/consumers/listeners/{id}/pause
 *     -> Pauses a specific listener container
 *
 *   POST /api/consumers/listeners/{id}/resume
 *     -> Resumes a paused listener container
 *
 *   GET /api/consumers/listeners
 *     -> Lists all listener containers and their status
 */
@RestController
@RequestMapping("/api/consumers")
public class ConsumerController {

    private static final Logger log = LoggerFactory.getLogger(ConsumerController.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    @Value("${app.kafka.topics.basic}")
    private String basicTopic;

    @Value("${app.kafka.topics.batch}")
    private String batchTopic;

    @Value("${app.kafka.topics.manual}")
    private String manualTopic;

    @Value("${app.kafka.topics.group-demo}")
    private String groupDemoTopic;

    public ConsumerController(
            KafkaTemplate<String, String> kafkaTemplate,
            KafkaListenerEndpointRegistry listenerRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.listenerRegistry = listenerRegistry;
    }

    // =========================================================================
    // Produce messages to test consumers
    // =========================================================================

    /**
     * Send a single message to the basic consumer topic.
     *
     * Example:
     *   curl -X POST "http://localhost:8083/api/consumers/basic/send?message=Hello+Kafka"
     */
    @PostMapping("/basic/send")
    public Map<String, String> sendToBasic(
            @RequestParam(defaultValue = "Hello from basic endpoint") String message) {

        String key = "basic-" + UUID.randomUUID().toString().substring(0, 8);
        kafkaTemplate.send(basicTopic, key, message);
        log.info("[Controller] Sent to {}: key={}, value={}", basicTopic, key, message);

        return Map.of("status", "sent", "topic", basicTopic, "key", key, "message", message);
    }

    /**
     * Send multiple messages to the batch consumer topic.
     * The batch consumer should receive them as a group.
     *
     * Example:
     *   curl -X POST "http://localhost:8083/api/consumers/batch/send?count=50"
     */
    @PostMapping("/batch/send")
    public Map<String, Object> sendToBatch(
            @RequestParam(defaultValue = "100") int count) {

        IntStream.rangeClosed(1, count).forEach(i -> {
            String key = "batch-" + i;
            String value = "Batch message #" + i;
            kafkaTemplate.send(batchTopic, key, value);
        });

        log.info("[Controller] Sent {} messages to {}", count, batchTopic);
        return Map.of("status", "sent", "topic", batchTopic, "count", count);
    }

    /**
     * Send a message to the manual-ack consumer topic.
     * Send "ERROR" in the message to trigger failure handling.
     *
     * Example:
     *   curl -X POST "http://localhost:8083/api/consumers/manual/send?message=process+this"
     *   curl -X POST "http://localhost:8083/api/consumers/manual/send?message=ERROR+bad+data"
     */
    @PostMapping("/manual/send")
    public Map<String, String> sendToManual(
            @RequestParam(defaultValue = "Manual ack message") String message) {

        String key = "manual-" + UUID.randomUUID().toString().substring(0, 8);
        kafkaTemplate.send(manualTopic, key, message);
        log.info("[Controller] Sent to {}: key={}, value={}", manualTopic, key, message);

        return Map.of("status", "sent", "topic", manualTopic, "key", key, "message", message);
    }

    /**
     * Send messages to the group-demo topic.
     * Watch the logs to see how group-a and group-b consumers receive them.
     * Messages are distributed across partitions using the key hash.
     *
     * Example:
     *   curl -X POST "http://localhost:8083/api/consumers/group-demo/send?count=20"
     */
    @PostMapping("/group-demo/send")
    public Map<String, Object> sendToGroupDemo(
            @RequestParam(defaultValue = "20") int count) {

        IntStream.rangeClosed(1, count).forEach(i -> {
            // Use different keys to spread across partitions
            String key = "key-" + (i % 6);  // 6 keys for 6 partitions
            String value = "Group demo message #" + i;
            kafkaTemplate.send(groupDemoTopic, key, value);
        });

        log.info("[Controller] Sent {} messages to {}", count, groupDemoTopic);
        return Map.of("status", "sent", "topic", groupDemoTopic, "count", count);
    }

    /**
     * Send a message that will cause an error (triggers retry + DLT).
     *
     * Example:
     *   curl -X POST "http://localhost:8083/api/consumers/error/send"
     */
    @PostMapping("/error/send")
    public Map<String, String> sendErrorMessage(
            @RequestParam(defaultValue = "This message contains ERROR and will fail") String message) {

        String key = "error-" + UUID.randomUUID().toString().substring(0, 8);
        kafkaTemplate.send(manualTopic, key, message);
        log.info("[Controller] Sent error-triggering message to {}", manualTopic);

        return Map.of("status", "sent", "topic", manualTopic, "key", key,
                "note", "Watch logs for retry attempts and DLT forwarding");
    }

    // =========================================================================
    // Consumer Listener Management (Pause/Resume)
    // =========================================================================

    /**
     * List all registered listener containers and their running status.
     *
     * Each @KafkaListener creates a container identified by its `id` attribute
     * (or a generated ID if none specified). You can pause/resume by ID.
     *
     * Example:
     *   curl http://localhost:8083/api/consumers/listeners
     */
    @GetMapping("/listeners")
    public Map<String, Object> listListeners() {
        Map<String, Object> listeners = new HashMap<>();

        for (String id : listenerRegistry.getListenerContainerIds()) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(id);
            if (container != null) {
                Map<String, Object> info = new HashMap<>();
                info.put("running", container.isRunning());
                info.put("paused", container.isContainerPaused());
                info.put("groupId", container.getGroupId());
                listeners.put(id, info);
            }
        }

        return listeners;
    }

    /**
     * Pause a listener container. The consumer stops polling but stays
     * in the group (heartbeats continue). No rebalance is triggered.
     *
     * Use case: Temporarily stop processing during maintenance.
     *
     * Example:
     *   curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/pause
     */
    @PostMapping("/listeners/{id}/pause")
    public Map<String, String> pauseListener(@PathVariable String id) {
        MessageListenerContainer container = listenerRegistry.getListenerContainer(id);
        if (container == null) {
            return Map.of("status", "error", "message", "Listener not found: " + id);
        }
        container.pause();
        log.info("[Controller] Paused listener: {}", id);
        return Map.of("status", "paused", "listener", id);
    }

    /**
     * Resume a paused listener container.
     *
     * Example:
     *   curl -X POST http://localhost:8083/api/consumers/listeners/listener-a1/resume
     */
    @PostMapping("/listeners/{id}/resume")
    public Map<String, String> resumeListener(@PathVariable String id) {
        MessageListenerContainer container = listenerRegistry.getListenerContainer(id);
        if (container == null) {
            return Map.of("status", "error", "message", "Listener not found: " + id);
        }
        container.resume();
        log.info("[Controller] Resumed listener: {}", id);
        return Map.of("status", "resumed", "listener", id);
    }
}
