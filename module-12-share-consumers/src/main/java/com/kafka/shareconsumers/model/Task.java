package com.kafka.shareconsumers.model;

/**
 * =============================================================================
 * Task - A unit of work for the share group task queue
 * =============================================================================
 *
 * This POJO represents an individual task that is produced to a Kafka topic
 * and consumed by share group workers. Each task is independent and can be
 * processed by any worker in the share group.
 *
 * KEY DESIGN DECISIONS:
 *
 *   1. taskId: A unique identifier for the task. This is also used as the
 *      Kafka record key, which determines the partition. However, in share
 *      groups, the partition does not determine which consumer processes the
 *      record -- any consumer can get any record from any partition.
 *      The taskId is critical for IDEMPOTENCY: if a record is delivered
 *      twice (due to lock timeout), the worker can check if this taskId
 *      was already processed.
 *
 *   2. taskType: Classifies the kind of work. In our demo:
 *      - "IMAGE_RESIZE"  → Simulates a 2-second image processing task (always succeeds)
 *      - "EMAIL_SEND"    → Simulates a 1-second email task (fails 20% of the time)
 *      - "PDF_GENERATE"  → Simulates a 3-second PDF task (fails if payload is empty)
 *      - "UNKNOWN"       → Represents an unrecognized task type (always rejected)
 *
 *   3. payload: Task-specific data. In a real system, this might be a JSON
 *      string containing the task parameters (e.g., image URL, email address,
 *      document template). We use a simple String for demonstration.
 *
 *   4. priority: An integer from 1 (low) to 5 (high). NOTE: Share groups
 *      do NOT natively support priority processing. All records are treated
 *      equally. If you need priority, use separate topics (one per priority
 *      level) with separate share groups, or implement application-level
 *      priority by checking the priority field and yielding low-priority
 *      tasks when the system is overloaded.
 *
 *   5. createdAt: Epoch milliseconds when the task was created. Useful for:
 *      - Measuring end-to-end latency (createdAt → processing time)
 *      - Implementing application-level TTL (skip tasks older than X minutes)
 *      - Debugging and auditing
 */
public class Task {

    // =========================================================================
    // Fields
    // =========================================================================

    /**
     * Unique identifier for this task.
     * Used as the Kafka record key and as an idempotency key.
     */
    private String taskId;

    /**
     * The type of work to perform.
     * Determines which processing logic is applied by the consumer.
     */
    private String taskType;

    /**
     * Task-specific data / parameters.
     * The consumer interprets this based on the taskType.
     */
    private String payload;

    /**
     * Priority level: 1 (lowest) to 5 (highest).
     * Note: Share groups do not natively support priority queuing.
     */
    private int priority;

    /**
     * Timestamp (epoch millis) when the task was created.
     * Set by the producer at submission time.
     */
    private long createdAt;

    // =========================================================================
    // Constructors
    // =========================================================================

    /**
     * Default no-args constructor.
     * Required by Jackson for JSON deserialization.
     * When Kafka deserializes a record value back into a Task object,
     * it uses this constructor and then calls the setters.
     */
    public Task() {
    }

    /**
     * All-args constructor for convenient creation.
     *
     * @param taskId   Unique identifier
     * @param taskType Type of work (e.g., "IMAGE_RESIZE", "EMAIL_SEND")
     * @param payload  Task-specific data
     * @param priority Priority level (1-5)
     * @param createdAt Creation timestamp (epoch millis)
     */
    public Task(String taskId, String taskType, String payload, int priority, long createdAt) {
        this.taskId = taskId;
        this.taskType = taskType;
        this.payload = payload;
        this.priority = priority;
        this.createdAt = createdAt;
    }

    // =========================================================================
    // Getters and Setters
    // =========================================================================
    // Standard JavaBean getters/setters required by:
    //   - Jackson (JSON serialization/deserialization)
    //   - Spring's JsonSerializer/JsonDeserializer
    //   - Any framework that uses reflection-based property access

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getTaskType() {
        return taskType;
    }

    public void setTaskType(String taskType) {
        this.taskType = taskType;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(long createdAt) {
        this.createdAt = createdAt;
    }

    // =========================================================================
    // toString
    // =========================================================================

    /**
     * Human-readable representation for logging.
     * Includes all fields so that log output is informative during debugging.
     */
    @Override
    public String toString() {
        return "Task{" +
                "taskId='" + taskId + '\'' +
                ", taskType='" + taskType + '\'' +
                ", payload='" + payload + '\'' +
                ", priority=" + priority +
                ", createdAt=" + createdAt +
                '}';
    }
}
