package com.kafka.shareconsumers.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.shareconsumers.model.Task;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * =============================================================================
 * TaskDistributionConsumer - Task Queue Pattern with Share Groups
 * =============================================================================
 *
 * This class implements a complete task distribution system using Kafka share
 * groups. It demonstrates the "work queue" pattern that is the primary use
 * case for KIP-932.
 *
 * PATTERN: Task Queue / Work Distribution
 * =========================================
 *   1. A producer submits tasks to a Kafka topic
 *   2. Multiple consumers in a share group pick up tasks independently
 *   3. Each task is processed by exactly one consumer (under normal conditions)
 *   4. If a consumer fails, the task is released for redelivery
 *   5. Permanently bad tasks are rejected (archived)
 *
 * This is the Kafka equivalent of:
 *   - RabbitMQ work queues with manual acknowledgment
 *   - Amazon SQS with visibility timeout
 *   - Redis-based task queues (Celery, Sidekiq)
 *
 * FAILURE CLASSIFICATION:
 * =======================
 * A critical part of the task queue pattern is classifying failures:
 *
 *   TEMPORARY (retriable) failures → RELEASE the record
 *     - Network timeouts, service unavailable, rate limiting
 *     - The task is fine, but the environment is temporarily broken
 *     - Another consumer (or the same one later) can retry
 *
 *   PERMANENT (non-retriable) failures → REJECT the record
 *     - Invalid JSON, missing required fields, unknown task type
 *     - The task itself is broken; retrying will always fail
 *     - Rejecting immediately saves delivery attempts
 *
 * SIMULATED TASK TYPES:
 * =====================
 *   - IMAGE_RESIZE  : 2-second processing, always succeeds
 *   - EMAIL_SEND    : 1-second processing, fails 20% of the time (temporary)
 *   - PDF_GENERATE  : 3-second processing, fails if payload is empty (permanent)
 *   - UNKNOWN       : Always rejected (permanent failure)
 *
 * TRACKING:
 * =========
 * This consumer tracks task processing status in a ConcurrentHashMap:
 *   - taskId → "COMPLETED" | "FAILED_TEMPORARY" | "FAILED_PERMANENT" | "PROCESSING"
 * This is exposed via the REST API for monitoring and debugging.
 *
 * NOTE: This component is initially DISABLED (@Component is present but
 * the start() method is commented out to avoid conflicting with
 * BasicShareConsumer on the same topic). Uncomment to activate.
 * Alternatively, rename the topic or group in application.yml.
 */
@Component
public class TaskDistributionConsumer {

    private static final Logger log = LoggerFactory.getLogger(TaskDistributionConsumer.class);

    // =========================================================================
    // Dependencies
    // =========================================================================

    /**
     * Share consumer properties from ShareConsumerConfig.
     * Contains group.id, group.type=share, deserializers, etc.
     */
    private final Properties shareConsumerProperties;

    /**
     * Jackson ObjectMapper for JSON deserialization.
     * We deserialize task JSON manually (instead of using Kafka's JsonDeserializer)
     * so we can catch deserialization errors and REJECT malformed records
     * immediately, without wasting delivery attempts.
     */
    private final ObjectMapper objectMapper;

    // =========================================================================
    // Configuration
    // =========================================================================

    @Value("${app.kafka.topics.tasks}")
    private String topic;

    @Value("${app.kafka.share-group.consumer-count}")
    private int consumerCount;

    // =========================================================================
    // Internal State
    // =========================================================================

    private ExecutorService executorService;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Random random = new Random();

    /**
     * Tracks the status of each task by taskId.
     * ConcurrentHashMap is thread-safe for concurrent reads/writes from
     * multiple consumer threads.
     *
     * Possible values:
     *   "PROCESSING"        - Task is currently being processed
     *   "COMPLETED"         - Task was successfully processed (ACCEPT)
     *   "FAILED_TEMPORARY"  - Task failed but was released for retry (RELEASE)
     *   "FAILED_PERMANENT"  - Task failed permanently and was rejected (REJECT)
     */
    private final ConcurrentHashMap<String, String> taskStatus = new ConcurrentHashMap<>();

    /**
     * Counters for monitoring and reporting.
     */
    private final AtomicLong completedCount = new AtomicLong(0);
    private final AtomicLong releasedCount = new AtomicLong(0);
    private final AtomicLong rejectedCount = new AtomicLong(0);

    // =========================================================================
    // Constructor
    // =========================================================================

    public TaskDistributionConsumer(
            @Qualifier("shareConsumerProperties") Properties shareConsumerProperties,
            ObjectMapper objectMapper) {
        this.shareConsumerProperties = shareConsumerProperties;
        this.objectMapper = objectMapper;
    }

    // =========================================================================
    // Lifecycle: Start
    // =========================================================================

    /**
     * Starts the task distribution consumers.
     *
     * NOTE: This is commented out by default to avoid running simultaneously
     * with BasicShareConsumer on the same topic. To use this consumer:
     *   Option A: Comment out BasicShareConsumer's @PostConstruct
     *   Option B: Use a different topic/group in application.yml
     *   Option C: Uncomment the @PostConstruct below
     */
    // @PostConstruct  // <-- Uncomment to activate this consumer
    public void start() {
        log.info("============================================================");
        log.info("Starting {} TaskDistributionConsumer threads for topic '{}'", consumerCount, topic);
        log.info("============================================================");

        running.set(true);
        executorService = Executors.newFixedThreadPool(consumerCount);

        for (int i = 0; i < consumerCount; i++) {
            final int workerId = i + 1;
            executorService.submit(() -> runWorker(workerId));
        }
    }

    // =========================================================================
    // Worker Loop
    // =========================================================================

    /**
     * The main worker loop for task processing.
     *
     * For each record:
     *   1. DESERIALIZE: Parse JSON into Task object
     *      → If parsing fails → REJECT (permanent failure, malformed record)
     *
     *   2. VALIDATE: Check required fields and task type
     *      → If validation fails → REJECT (permanent failure, invalid task)
     *
     *   3. PROCESS: Execute the task-specific logic
     *      → If processing succeeds → ACCEPT (task is done)
     *      → If processing fails (temporary) → RELEASE (retry later)
     *      → If processing fails (permanent) → REJECT (give up)
     *
     * This two-phase approach (validate first, then process) minimizes
     * wasted delivery attempts on permanently bad records.
     *
     * @param workerId Unique ID for this worker thread (for logging)
     */
    private void runWorker(int workerId) {
        log.info("[Worker-{}] Starting task distribution worker", workerId);

        // Create a new KafkaShareConsumer for this worker thread
        Properties props = new Properties();
        props.putAll(shareConsumerProperties);
        props.put("client.id", "task-worker-" + workerId);

        try (KafkaShareConsumer<String, String> shareConsumer = new KafkaShareConsumer<>(props)) {

            // Subscribe to the task topic
            shareConsumer.subscribe(Collections.singletonList(topic));
            log.info("[Worker-{}] Subscribed to topic '{}', waiting for tasks...", workerId, topic);

            while (running.get()) {
                // Poll for records (1 second timeout)
                ConsumerRecords<String, String> records = shareConsumer.poll(
                        Duration.ofMillis(1000)
                );

                for (ConsumerRecord<String, String> record : records) {
                    processTaskRecord(shareConsumer, record, workerId);
                }
            }

        } catch (Exception e) {
            log.error("[Worker-{}] Fatal error in task worker: {}", workerId, e.getMessage(), e);
        }

        log.info("[Worker-{}] Task distribution worker stopped", workerId);
    }

    /**
     * Processes a single task record with full error handling.
     *
     * This method demonstrates the recommended pattern for share consumer
     * record processing:
     *   1. Parse/validate first (REJECT on failure -- don't waste retries)
     *   2. Process the task (ACCEPT on success, RELEASE or REJECT on failure)
     *   3. Always acknowledge every record (never leave records unacknowledged)
     *
     * @param shareConsumer The share consumer to send acknowledgments through
     * @param record        The Kafka record containing the task JSON
     * @param workerId      Worker ID for logging
     */
    private void processTaskRecord(
            KafkaShareConsumer<String, String> shareConsumer,
            ConsumerRecord<String, String> record,
            int workerId) {

        // =====================================================================
        // Phase 1: DESERIALIZATION
        // =====================================================================
        // Parse the JSON value into a Task object.
        // If the JSON is malformed, this is a PERMANENT failure -- no amount
        // of retrying will fix bad JSON. REJECT immediately.

        Task task;
        try {
            task = objectMapper.readValue(record.value(), Task.class);
        } catch (Exception e) {
            // =================================================================
            // REJECT: Malformed JSON (poison pill)
            // =================================================================
            // This record can never be processed successfully.
            // Rejecting it immediately saves delivery attempts (the broker
            // won't redeliver it to other consumers).
            log.error("[Worker-{}] REJECT: Malformed JSON at partition={}, offset={}. " +
                            "Error: {}. Raw value: {}",
                    workerId, record.partition(), record.offset(),
                    e.getMessage(), record.value());

            shareConsumer.acknowledge(record, AcknowledgeType.REJECT);
            rejectedCount.incrementAndGet();
            return;
        }

        // =====================================================================
        // Phase 2: VALIDATION
        // =====================================================================
        // Check that the task has all required fields.
        // Missing required fields are also a permanent failure.

        if (task.getTaskId() == null || task.getTaskId().isEmpty()) {
            log.error("[Worker-{}] REJECT: Task has no taskId at partition={}, offset={}",
                    workerId, record.partition(), record.offset());
            shareConsumer.acknowledge(record, AcknowledgeType.REJECT);
            rejectedCount.incrementAndGet();
            return;
        }

        // Track the task as "PROCESSING"
        taskStatus.put(task.getTaskId(), "PROCESSING");

        log.info("[Worker-{}] Processing task: id={}, type={}, priority={}, partition={}, offset={}",
                workerId, task.getTaskId(), task.getTaskType(),
                task.getPriority(), record.partition(), record.offset());

        // =====================================================================
        // Phase 3: TASK EXECUTION
        // =====================================================================
        // Execute the task based on its type.
        // Different task types have different processing logic and failure modes.

        try {
            executeTask(task, workerId);

            // =================================================================
            // ACCEPT: Task completed successfully
            // =================================================================
            shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);
            taskStatus.put(task.getTaskId(), "COMPLETED");
            completedCount.incrementAndGet();

            long latencyMs = System.currentTimeMillis() - task.getCreatedAt();
            log.info("[Worker-{}] ACCEPT: Task {} completed successfully. " +
                            "Type={}, Latency={}ms",
                    workerId, task.getTaskId(), task.getTaskType(), latencyMs);

        } catch (TemporaryTaskException e) {
            // =================================================================
            // RELEASE: Temporary failure (retriable)
            // =================================================================
            // The task might succeed if another consumer tries it later
            // (e.g., after a downstream service recovers).
            //
            // RELEASE moves the record back to Available state.
            // The delivery count is incremented. If it exceeds max.delivery.count,
            // the broker will archive the record automatically.
            log.warn("[Worker-{}] RELEASE: Task {} failed temporarily. " +
                            "Type={}, Error={}. Will be retried by another consumer.",
                    workerId, task.getTaskId(), task.getTaskType(), e.getMessage());

            shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);
            taskStatus.put(task.getTaskId(), "FAILED_TEMPORARY");
            releasedCount.incrementAndGet();

        } catch (PermanentTaskException e) {
            // =================================================================
            // REJECT: Permanent failure (non-retriable)
            // =================================================================
            // The task will never succeed regardless of which consumer tries it.
            // REJECT moves it to Archived state immediately.
            log.error("[Worker-{}] REJECT: Task {} failed permanently. " +
                            "Type={}, Error={}. Will NOT be retried.",
                    workerId, task.getTaskId(), task.getTaskType(), e.getMessage());

            shareConsumer.acknowledge(record, AcknowledgeType.REJECT);
            taskStatus.put(task.getTaskId(), "FAILED_PERMANENT");
            rejectedCount.incrementAndGet();
        }
    }

    // =========================================================================
    // Task Execution Logic
    // =========================================================================

    /**
     * Executes a task based on its type.
     *
     * This method simulates real task processing with different characteristics:
     *   - IMAGE_RESIZE  : Slow (2s), always succeeds
     *   - EMAIL_SEND    : Fast (1s), fails 20% of the time (temporary)
     *   - PDF_GENERATE  : Slow (3s), fails if payload is empty (permanent)
     *   - UNKNOWN       : Always fails permanently
     *
     * In a real application, this is where you'd call your business logic:
     *   - Call an external API
     *   - Process a file
     *   - Execute a database operation
     *   - Send a notification
     *
     * @param task     The task to execute
     * @param workerId Worker ID for logging
     * @throws TemporaryTaskException If the task fails but can be retried
     * @throws PermanentTaskException If the task fails and cannot be retried
     */
    private void executeTask(Task task, int workerId) throws TemporaryTaskException, PermanentTaskException {
        String taskType = task.getTaskType();

        switch (taskType != null ? taskType : "") {

            case "IMAGE_RESIZE":
                // ---------------------------------------------------------
                // IMAGE_RESIZE: Simulates image processing
                // Takes 2 seconds, always succeeds.
                // ---------------------------------------------------------
                log.info("[Worker-{}] Resizing image: {}", workerId, task.getPayload());
                simulateProcessing(2000);  // 2-second processing time
                break;

            case "EMAIL_SEND":
                // ---------------------------------------------------------
                // EMAIL_SEND: Simulates sending an email
                // Takes 1 second, fails 20% of the time.
                // Failures are TEMPORARY (e.g., SMTP server unavailable).
                // ---------------------------------------------------------
                log.info("[Worker-{}] Sending email: {}", workerId, task.getPayload());
                simulateProcessing(1000);  // 1-second processing time

                // Simulate 20% failure rate (temporary failure)
                if (random.nextInt(100) < 20) {
                    throw new TemporaryTaskException(
                            "SMTP server temporarily unavailable (simulated failure)");
                }
                break;

            case "PDF_GENERATE":
                // ---------------------------------------------------------
                // PDF_GENERATE: Simulates PDF generation
                // Takes 3 seconds, fails if payload is empty.
                // Empty payload is a PERMANENT failure (bad input data).
                // ---------------------------------------------------------
                if (task.getPayload() == null || task.getPayload().isEmpty()) {
                    // Permanent failure: the task data is invalid
                    throw new PermanentTaskException(
                            "Cannot generate PDF: payload is empty (missing template data)");
                }

                log.info("[Worker-{}] Generating PDF: {}", workerId, task.getPayload());
                simulateProcessing(3000);  // 3-second processing time
                break;

            default:
                // ---------------------------------------------------------
                // UNKNOWN: Unrecognized task type
                // This is a PERMANENT failure -- we don't know how to
                // process this task type, and retrying won't help.
                // ---------------------------------------------------------
                throw new PermanentTaskException(
                        "Unknown task type: '" + taskType + "'. Cannot process.");
        }
    }

    /**
     * Simulates processing time by sleeping for the given duration.
     *
     * In a real application, this would be replaced by actual I/O-bound
     * or CPU-bound processing (API calls, file processing, etc.).
     *
     * @param millis How long to "process" in milliseconds
     */
    private void simulateProcessing(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            // Restore the interrupt flag -- the consumer's poll loop
            // will detect the interruption and exit gracefully
            Thread.currentThread().interrupt();
        }
    }

    // =========================================================================
    // Custom Exception Classes
    // =========================================================================

    /**
     * Exception indicating a temporary failure that should be retried.
     * When caught, the record is RELEASED for redelivery.
     */
    public static class TemporaryTaskException extends Exception {
        public TemporaryTaskException(String message) {
            super(message);
        }
    }

    /**
     * Exception indicating a permanent failure that should NOT be retried.
     * When caught, the record is REJECTED (archived).
     */
    public static class PermanentTaskException extends Exception {
        public PermanentTaskException(String message) {
            super(message);
        }
    }

    // =========================================================================
    // Lifecycle: Shutdown
    // =========================================================================

    @PreDestroy
    public void stop() {
        log.info("Stopping TaskDistributionConsumer threads...");
        running.set(false);

        if (executorService != null) {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        log.info("TaskDistributionConsumer stopped. Stats: completed={}, released={}, rejected={}",
                completedCount.get(), releasedCount.get(), rejectedCount.get());
    }

    // =========================================================================
    // Public Accessors (for REST API / monitoring)
    // =========================================================================

    /**
     * Returns the task status map (taskId → status string).
     * Used by ShareConsumerController for the /status endpoint.
     */
    public Map<String, String> getTaskStatus() {
        return new ConcurrentHashMap<>(taskStatus);
    }

    /** Number of tasks successfully completed (ACCEPT). */
    public long getCompletedCount() {
        return completedCount.get();
    }

    /** Number of tasks released for retry (RELEASE). */
    public long getReleasedCount() {
        return releasedCount.get();
    }

    /** Number of tasks permanently rejected (REJECT). */
    public long getRejectedCount() {
        return rejectedCount.get();
    }

    /** Whether the consumer workers are running. */
    public boolean isRunning() {
        return running.get();
    }
}
