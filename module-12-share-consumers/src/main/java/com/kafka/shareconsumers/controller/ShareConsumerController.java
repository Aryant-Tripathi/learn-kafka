package com.kafka.shareconsumers.controller;

import com.kafka.shareconsumers.consumer.BasicShareConsumer;
import com.kafka.shareconsumers.consumer.TaskDistributionConsumer;
import com.kafka.shareconsumers.model.Task;
import com.kafka.shareconsumers.producer.TaskProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * =============================================================================
 * ShareConsumerController - REST API for Share Consumer Demonstration
 * =============================================================================
 *
 * This controller provides REST endpoints to interact with the share consumer
 * demo application. It allows you to:
 *
 *   1. Submit individual tasks (POST /api/share/tasks/submit)
 *   2. Submit batches of tasks (POST /api/share/tasks/batch)
 *   3. Generate demo tasks of various types (POST /api/share/tasks/demo)
 *   4. View processing status and metrics (GET /api/share/status)
 *
 * HOW TO USE:
 * ===========
 * 1. Start the application:
 *      mvn spring-boot:run -pl module-12-share-consumers
 *
 * 2. Submit a single task:
 *      curl -X POST http://localhost:8092/api/share/tasks/submit \
 *        -H "Content-Type: application/json" \
 *        -d '{"taskType":"IMAGE_RESIZE","payload":"image.jpg","priority":3}'
 *
 * 3. Submit a batch:
 *      curl -X POST http://localhost:8092/api/share/tasks/batch \
 *        -H "Content-Type: application/json" \
 *        -d '[{"taskType":"EMAIL_SEND","payload":"user@example.com","priority":2}]'
 *
 * 4. Generate demo tasks:
 *      curl -X POST "http://localhost:8092/api/share/tasks/demo?count=20"
 *
 * 5. Check status:
 *      curl http://localhost:8092/api/share/status
 *
 * OBSERVING SHARE GROUP BEHAVIOR:
 * ================================
 * Watch the application logs while submitting tasks. You will see:
 *   - Tasks distributed across multiple consumer threads
 *   - Each consumer thread identified by [Consumer-N] or [Worker-N]
 *   - Records from the SAME partition going to DIFFERENT consumers
 *   - Failed tasks being released and picked up by other consumers
 *   - Rejected tasks being permanently archived
 */
@RestController
@RequestMapping("/api/share")
public class ShareConsumerController {

    private static final Logger log = LoggerFactory.getLogger(ShareConsumerController.class);

    // =========================================================================
    // Dependencies
    // =========================================================================

    /**
     * The task producer for sending tasks to Kafka.
     * Uses Spring Kafka's KafkaTemplate under the hood.
     */
    private final TaskProducer taskProducer;

    /**
     * Reference to the basic share consumer for monitoring.
     * Used to check if consumers are running and how many records they've processed.
     */
    private final BasicShareConsumer basicShareConsumer;

    /**
     * Reference to the task distribution consumer for monitoring.
     * Provides detailed per-task status and failure/success counts.
     */
    private final TaskDistributionConsumer taskDistributionConsumer;

    // =========================================================================
    // Constructor
    // =========================================================================

    /**
     * Spring injects all dependencies automatically.
     */
    public ShareConsumerController(
            TaskProducer taskProducer,
            BasicShareConsumer basicShareConsumer,
            TaskDistributionConsumer taskDistributionConsumer) {
        this.taskProducer = taskProducer;
        this.basicShareConsumer = basicShareConsumer;
        this.taskDistributionConsumer = taskDistributionConsumer;
    }

    // =========================================================================
    // Endpoint: Submit a Single Task
    // =========================================================================

    /**
     * POST /api/share/tasks/submit
     *
     * Submits a single task to the Kafka topic. The task will be picked up
     * by one of the share group consumers.
     *
     * Request body example:
     * {
     *   "taskType": "IMAGE_RESIZE",
     *   "payload": "image.jpg",
     *   "priority": 3
     * }
     *
     * The taskId and createdAt will be auto-generated if not provided.
     *
     * @param task The task to submit (JSON request body)
     * @return Response with the submitted task details
     */
    @PostMapping("/tasks/submit")
    public ResponseEntity<Map<String, Object>> submitTask(@RequestBody Task task) {
        log.info("REST: Submitting task: type={}, payload={}, priority={}",
                task.getTaskType(), task.getPayload(), task.getPriority());

        // Send the task to Kafka via the producer
        taskProducer.sendTask(task);

        // Build response
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "submitted");
        response.put("taskId", task.getTaskId());
        response.put("taskType", task.getTaskType());
        response.put("message", "Task submitted to share group. " +
                "It will be processed by one of the share consumers.");

        return ResponseEntity.ok(response);
    }

    // =========================================================================
    // Endpoint: Submit a Batch of Tasks
    // =========================================================================

    /**
     * POST /api/share/tasks/batch
     *
     * Submits multiple tasks at once. Each task is sent as a separate Kafka
     * record and will be independently distributed among share consumers.
     *
     * Request body example:
     * [
     *   {"taskType": "IMAGE_RESIZE", "payload": "img1.jpg", "priority": 3},
     *   {"taskType": "EMAIL_SEND", "payload": "user@test.com", "priority": 2},
     *   {"taskType": "PDF_GENERATE", "payload": "report.pdf", "priority": 5}
     * ]
     *
     * @param tasks List of tasks to submit
     * @return Response with submission summary
     */
    @PostMapping("/tasks/batch")
    public ResponseEntity<Map<String, Object>> submitBatch(@RequestBody List<Task> tasks) {
        log.info("REST: Submitting batch of {} tasks", tasks.size());

        // Send each task individually to Kafka
        // Each task becomes a separate Kafka record, which can be processed
        // by a different share consumer independently.
        int submitted = 0;
        for (Task task : tasks) {
            taskProducer.sendTask(task);
            submitted++;
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "submitted");
        response.put("totalTasks", submitted);
        response.put("message", String.format("%d tasks submitted to share group. " +
                "Each task will be independently distributed to a share consumer.", submitted));

        return ResponseEntity.ok(response);
    }

    // =========================================================================
    // Endpoint: Generate Demo Tasks
    // =========================================================================

    /**
     * POST /api/share/tasks/demo?count=20
     *
     * Generates a mix of demo tasks for testing. Creates tasks of different
     * types to demonstrate:
     *   - IMAGE_RESIZE: Always succeeds (slow, 2s)
     *   - EMAIL_SEND: Sometimes fails temporarily (1s, 20% failure rate)
     *   - PDF_GENERATE: Fails if payload empty (3s)
     *   - UNKNOWN: Always fails permanently
     *
     * The mix allows you to observe ACCEPT, RELEASE, and REJECT behavior
     * in the share consumer logs.
     *
     * @param count Number of tasks to generate (default 10)
     * @return Response with generation summary
     */
    @PostMapping("/tasks/demo")
    public ResponseEntity<Map<String, Object>> generateDemoTasks(
            @RequestParam(defaultValue = "10") int count) {

        log.info("REST: Generating {} demo tasks", count);

        // Define task types and their weights for random generation
        // This creates a realistic mix of task types
        String[][] taskTypes = {
                // {type, payload, probability weight description}
                {"IMAGE_RESIZE", "photo_" + UUID.randomUUID().toString().substring(0, 8) + ".jpg"},
                {"EMAIL_SEND", "user_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com"},
                {"PDF_GENERATE", "report_" + UUID.randomUUID().toString().substring(0, 8) + ".pdf"},
                {"PDF_GENERATE", ""},  // Empty payload -- will cause permanent failure
                {"UNKNOWN", "mystery_data"},  // Unknown type -- will be rejected
        };

        Random random = new Random();
        int generated = 0;

        for (int i = 0; i < count; i++) {
            // Pick a task type (weighted: more normal tasks, fewer failure cases)
            int typeIndex;
            int roll = random.nextInt(100);
            if (roll < 40) {
                typeIndex = 0;  // 40% IMAGE_RESIZE (always succeeds)
            } else if (roll < 70) {
                typeIndex = 1;  // 30% EMAIL_SEND (sometimes fails)
            } else if (roll < 85) {
                typeIndex = 2;  // 15% PDF_GENERATE with payload (usually succeeds)
            } else if (roll < 95) {
                typeIndex = 3;  // 10% PDF_GENERATE without payload (permanent failure)
            } else {
                typeIndex = 4;  // 5% UNKNOWN (permanent failure)
            }

            // Refresh payload with unique identifier for this specific task
            String payload = taskTypes[typeIndex][1];
            if (typeIndex == 0) {
                payload = "photo_" + UUID.randomUUID().toString().substring(0, 8) + ".jpg";
            } else if (typeIndex == 1) {
                payload = "user_" + UUID.randomUUID().toString().substring(0, 8) + "@example.com";
            } else if (typeIndex == 2) {
                payload = "report_" + UUID.randomUUID().toString().substring(0, 8) + ".pdf";
            }

            // Create and send the task
            taskProducer.sendTask(
                    taskTypes[typeIndex][0],  // task type
                    payload,                  // payload
                    random.nextInt(5) + 1     // random priority 1-5
            );
            generated++;
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "generated");
        response.put("totalGenerated", generated);
        response.put("taskTypeMix", "~40% IMAGE_RESIZE, ~30% EMAIL_SEND, " +
                "~15% PDF_GENERATE (valid), ~10% PDF_GENERATE (empty), ~5% UNKNOWN");
        response.put("message", "Demo tasks generated. Watch the logs to see " +
                "share consumers distribute and process them.");

        return ResponseEntity.ok(response);
    }

    // =========================================================================
    // Endpoint: Consumer Status
    // =========================================================================

    /**
     * GET /api/share/status
     *
     * Returns the current status of all share consumers, including:
     *   - Whether consumers are running
     *   - Total records processed (BasicShareConsumer)
     *   - Task completion/failure/rejection counts (TaskDistributionConsumer)
     *   - Per-task status details
     *
     * This endpoint is useful for:
     *   - Monitoring the health of the share consumer application
     *   - Debugging task processing issues
     *   - Verifying that tasks are distributed across consumers
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new LinkedHashMap<>();

        // =====================================================================
        // BasicShareConsumer status
        // =====================================================================
        Map<String, Object> basicStatus = new LinkedHashMap<>();
        basicStatus.put("running", basicShareConsumer.isRunning());
        basicStatus.put("totalRecordsProcessed", basicShareConsumer.getTotalProcessed());
        status.put("basicShareConsumer", basicStatus);

        // =====================================================================
        // TaskDistributionConsumer status
        // =====================================================================
        Map<String, Object> taskStatus = new LinkedHashMap<>();
        taskStatus.put("running", taskDistributionConsumer.isRunning());
        taskStatus.put("completed", taskDistributionConsumer.getCompletedCount());
        taskStatus.put("released", taskDistributionConsumer.getReleasedCount());
        taskStatus.put("rejected", taskDistributionConsumer.getRejectedCount());
        taskStatus.put("taskDetails", taskDistributionConsumer.getTaskStatus());
        status.put("taskDistributionConsumer", taskStatus);

        // =====================================================================
        // Share group info
        // =====================================================================
        Map<String, Object> shareGroupInfo = new LinkedHashMap<>();
        shareGroupInfo.put("note", "Share groups distribute records across all consumers. " +
                "No partition assignment. Per-record acknowledgment.");
        shareGroupInfo.put("documentation", "See EXPLANATION.md for detailed architecture documentation");
        status.put("shareGroupInfo", shareGroupInfo);

        return ResponseEntity.ok(status);
    }
}
