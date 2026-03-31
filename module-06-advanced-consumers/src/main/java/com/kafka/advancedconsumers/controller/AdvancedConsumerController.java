package com.kafka.advancedconsumers.controller;

import com.kafka.advancedconsumers.consumer.ManualAssignmentConsumer;
import com.kafka.advancedconsumers.consumer.SeekConsumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * REST controller for testing advanced consumer patterns.
 *
 * SEEK ENDPOINTS:
 * - POST /api/consumer/seek/beginning     - Seek to beginning of all partitions
 * - POST /api/consumer/seek/end           - Seek to end of all partitions
 * - POST /api/consumer/seek/offset        - Seek to a specific offset
 * - POST /api/consumer/seek/timestamp     - Seek to a timestamp
 *
 * MANUAL ASSIGNMENT ENDPOINTS:
 * - POST /api/consumer/manual/start       - Start manual consumer with partition assignment
 * - POST /api/consumer/manual/stop        - Stop the manual consumer
 *
 * CONTAINER MANAGEMENT ENDPOINTS:
 * - GET  /api/consumer/status             - Get all container statuses
 * - POST /api/consumer/container/pause    - Pause a listener container
 * - POST /api/consumer/container/resume   - Resume a listener container
 */
@RestController
@RequestMapping("/api/consumer")
public class AdvancedConsumerController {

    private static final Logger log = LoggerFactory.getLogger(AdvancedConsumerController.class);

    private final SeekConsumer seekConsumer;
    private final ManualAssignmentConsumer manualAssignmentConsumer;
    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Value("${kafka.topics.seek-demo:seek-demo-topic}")
    private String seekTopic;

    @Value("${kafka.topics.manual-assign:manual-assign-topic}")
    private String manualAssignTopic;

    public AdvancedConsumerController(
            SeekConsumer seekConsumer,
            ManualAssignmentConsumer manualAssignmentConsumer,
            KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry) {
        this.seekConsumer = seekConsumer;
        this.manualAssignmentConsumer = manualAssignmentConsumer;
        this.kafkaListenerEndpointRegistry = kafkaListenerEndpointRegistry;
    }

    // -------------------------------------------------------
    // Seek Operations
    // -------------------------------------------------------

    /**
     * Seek all assigned partitions of the seek-demo topic to the beginning.
     *
     * After this call, the consumer will re-read all messages from offset 0.
     * The committed offset is NOT changed -- only the local consumer position.
     *
     * Example:
     *   curl -X POST http://localhost:8086/api/consumer/seek/beginning
     */
    @PostMapping("/seek/beginning")
    public ResponseEntity<Map<String, String>> seekToBeginning(
            @RequestParam(value = "topic", required = false) String topic) {

        String targetTopic = topic != null ? topic : seekTopic;
        seekConsumer.seekToBeginning(targetTopic);

        return ResponseEntity.ok(Map.of(
                "action", "seekToBeginning",
                "topic", targetTopic,
                "status", "seek_triggered"
        ));
    }

    /**
     * Seek all assigned partitions of the seek-demo topic to the end.
     *
     * After this call, the consumer will only see new messages.
     *
     * Example:
     *   curl -X POST http://localhost:8086/api/consumer/seek/end
     */
    @PostMapping("/seek/end")
    public ResponseEntity<Map<String, String>> seekToEnd(
            @RequestParam(value = "topic", required = false) String topic) {

        String targetTopic = topic != null ? topic : seekTopic;
        seekConsumer.seekToEnd(targetTopic);

        return ResponseEntity.ok(Map.of(
                "action", "seekToEnd",
                "topic", targetTopic,
                "status", "seek_triggered"
        ));
    }

    /**
     * Seek a specific partition to a specific offset.
     *
     * Example:
     *   curl -X POST "http://localhost:8086/api/consumer/seek/offset?topic=seek-demo-topic&partition=0&offset=50"
     */
    @PostMapping("/seek/offset")
    public ResponseEntity<Map<String, Object>> seekToOffset(
            @RequestParam(value = "topic", required = false) String topic,
            @RequestParam("partition") int partition,
            @RequestParam("offset") long offset) {

        String targetTopic = topic != null ? topic : seekTopic;
        seekConsumer.seekToOffset(targetTopic, partition, offset);

        return ResponseEntity.ok(Map.of(
                "action", "seekToOffset",
                "topic", targetTopic,
                "partition", partition,
                "offset", offset,
                "status", "seek_triggered"
        ));
    }

    /**
     * Seek all partitions to a timestamp.
     *
     * The consumer will find the first offset with a timestamp >= the given value
     * and start consuming from there.
     *
     * Example (seek to 2 hours ago):
     *   curl -X POST "http://localhost:8086/api/consumer/seek/timestamp?timestamp=$(date -v-2H +%s000)"
     */
    @PostMapping("/seek/timestamp")
    public ResponseEntity<Map<String, Object>> seekToTimestamp(
            @RequestParam(value = "topic", required = false) String topic,
            @RequestParam("timestamp") long timestamp) {

        String targetTopic = topic != null ? topic : seekTopic;
        seekConsumer.seekToTimestamp(targetTopic, timestamp);

        return ResponseEntity.ok(Map.of(
                "action", "seekToTimestamp",
                "topic", targetTopic,
                "timestamp", timestamp,
                "status", "seek_triggered"
        ));
    }

    // -------------------------------------------------------
    // Manual Assignment Consumer
    // -------------------------------------------------------

    /**
     * Start the manual assignment consumer.
     *
     * Assigns specific partitions and optionally seeks to a starting offset.
     *
     * Example:
     *   curl -X POST http://localhost:8086/api/consumer/manual/start \
     *     -H "Content-Type: application/json" \
     *     -d '{"topic": "manual-assign-topic", "partitions": [0, 1], "startOffset": -1}'
     *
     * startOffset values:
     *   -1 = seek to beginning
     *   -2 = seek to end (only new messages)
     *   >= 0 = seek to specific offset
     */
    @PostMapping("/manual/start")
    public ResponseEntity<Map<String, Object>> startManualConsumer(
            @RequestBody Map<String, Object> request) {

        String topic = (String) request.getOrDefault("topic", manualAssignTopic);

        @SuppressWarnings("unchecked")
        List<Integer> partitions = (List<Integer>) request.getOrDefault(
                "partitions", List.of(0));

        long startOffset = request.containsKey("startOffset")
                ? ((Number) request.get("startOffset")).longValue()
                : -1;

        manualAssignmentConsumer.start(topic, partitions, startOffset);

        return ResponseEntity.ok(Map.of(
                "action", "start",
                "consumer", "manual-assignment",
                "topic", topic,
                "partitions", partitions,
                "startOffset", startOffset,
                "status", "started"
        ));
    }

    /**
     * Stop the manual assignment consumer.
     *
     * Example:
     *   curl -X POST http://localhost:8086/api/consumer/manual/stop
     */
    @PostMapping("/manual/stop")
    public ResponseEntity<Map<String, String>> stopManualConsumer() {
        manualAssignmentConsumer.stop();

        return ResponseEntity.ok(Map.of(
                "action", "stop",
                "consumer", "manual-assignment",
                "status", "stopped"
        ));
    }

    // -------------------------------------------------------
    // Container Lifecycle Management
    // -------------------------------------------------------

    /**
     * Get status of all listener containers.
     *
     * Shows whether each @KafkaListener container is running, paused, or stopped.
     * The container ID corresponds to the 'id' attribute of @KafkaListener.
     *
     * Example:
     *   curl http://localhost:8086/api/consumer/status
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> statuses = kafkaListenerEndpointRegistry
                .getListenerContainerIds()
                .stream()
                .collect(Collectors.toMap(
                        id -> id,
                        id -> {
                            MessageListenerContainer container =
                                    kafkaListenerEndpointRegistry.getListenerContainer(id);
                            if (container == null) return "unknown";
                            return Map.of(
                                    "running", container.isRunning(),
                                    "paused", container.isContainerPaused(),
                                    "groupId", container.getGroupId() != null
                                            ? container.getGroupId() : "N/A"
                            );
                        }
                ));

        // Add manual consumer status
        statuses.put("manual-assignment-consumer", Map.of(
                "running", manualAssignmentConsumer.isRunning()
        ));

        // Add seek consumer assigned partitions
        Set<String> assignedPartitions = seekConsumer.getAssignedPartitions()
                .keySet()
                .stream()
                .map(TopicPartition::toString)
                .collect(Collectors.toSet());
        statuses.put("seek-consumer-assigned-partitions", assignedPartitions);

        return ResponseEntity.ok(statuses);
    }

    /**
     * Pause a listener container by ID.
     *
     * Paused containers keep the consumer in the group (heartbeats continue)
     * but poll() returns empty. No messages are processed.
     *
     * Example:
     *   curl -X POST "http://localhost:8086/api/consumer/container/pause?id=seekConsumerContainer"
     */
    @PostMapping("/container/pause")
    public ResponseEntity<Map<String, String>> pauseContainer(
            @RequestParam("id") String containerId) {

        MessageListenerContainer container =
                kafkaListenerEndpointRegistry.getListenerContainer(containerId);

        if (container == null) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Container not found: " + containerId));
        }

        container.pause();
        log.info("Container paused: {}", containerId);

        return ResponseEntity.ok(Map.of(
                "action", "pause",
                "containerId", containerId,
                "status", "paused"
        ));
    }

    /**
     * Resume a paused listener container.
     *
     * Example:
     *   curl -X POST "http://localhost:8086/api/consumer/container/resume?id=seekConsumerContainer"
     */
    @PostMapping("/container/resume")
    public ResponseEntity<Map<String, String>> resumeContainer(
            @RequestParam("id") String containerId) {

        MessageListenerContainer container =
                kafkaListenerEndpointRegistry.getListenerContainer(containerId);

        if (container == null) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Container not found: " + containerId));
        }

        container.resume();
        log.info("Container resumed: {}", containerId);

        return ResponseEntity.ok(Map.of(
                "action", "resume",
                "containerId", containerId,
                "status", "resumed"
        ));
    }
}
