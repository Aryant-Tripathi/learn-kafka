package com.kafka.shareconsumers.producer;

import com.kafka.shareconsumers.model.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * =============================================================================
 * TaskProducer - Produces Task Records to Kafka
 * =============================================================================
 *
 * This producer sends Task objects to the Kafka topic that share consumers
 * subscribe to.
 *
 * KEY INSIGHT: The producer is COMPLETELY UNAFFECTED by share groups.
 * =======================================================================
 * Share groups only change how consumers read from topics. The producer
 * uses the standard KafkaTemplate / KafkaProducer API. Records are produced
 * to topics and partitions in exactly the same way, regardless of whether
 * consumers use traditional consumer groups or share groups.
 *
 * The producer sends Task objects serialized as JSON. The task ID is used
 * as the record key, which determines the partition assignment. However,
 * in share groups, the partition does NOT determine which consumer processes
 * the record -- the broker distributes records across all share group
 * members regardless of partition.
 *
 * WHY USE KafkaTemplate (Spring Kafka) INSTEAD OF RAW KafkaProducer?
 * ==================================================================
 * Unlike the consumer side (where we must use raw KafkaShareConsumer because
 * Spring Kafka doesn't support it yet), the producer side works perfectly
 * with Spring Kafka's KafkaTemplate. There is no "ShareProducer" -- producing
 * is the same regardless of consumer type.
 */
@Component
public class TaskProducer {

    private static final Logger log = LoggerFactory.getLogger(TaskProducer.class);

    // =========================================================================
    // Dependencies
    // =========================================================================

    /**
     * Spring Kafka's KafkaTemplate -- a high-level wrapper around KafkaProducer.
     * Auto-configured by Spring Boot based on spring.kafka.producer.* properties
     * in application.yml.
     *
     * The template is typed <String, Task>:
     *   - String key (task ID) serialized by StringSerializer
     *   - Task value serialized by JsonSerializer (configured in application.yml)
     */
    private final KafkaTemplate<String, Task> kafkaTemplate;

    /**
     * The topic to send tasks to.
     * This is the same topic that share consumers subscribe to.
     */
    @Value("${app.kafka.topics.tasks}")
    private String tasksTopic;

    // =========================================================================
    // Constructor
    // =========================================================================

    /**
     * Spring injects the KafkaTemplate automatically.
     * The template is created by Spring Boot's KafkaAutoConfiguration based on
     * the producer properties in application.yml.
     */
    public TaskProducer(KafkaTemplate<String, Task> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // =========================================================================
    // Send Methods
    // =========================================================================

    /**
     * Sends a single task to the Kafka topic.
     *
     * The task ID is used as the record KEY. This means:
     *   - Records with the same task ID go to the same partition
     *     (Kafka's default partitioner hashes the key)
     *   - BUT in share groups, the partition doesn't matter for consumer assignment
     *     -- any consumer can get any record from any partition
     *   - The key is still useful for log compaction and debugging
     *
     * We use the ASYNC send method (returns CompletableFuture) because:
     *   - Producing should not block the calling thread
     *   - We log success/failure in callbacks
     *   - The caller (REST controller) doesn't need to wait for Kafka to ack
     *
     * @param task The task to send
     * @return CompletableFuture that completes when Kafka acknowledges the record
     */
    public CompletableFuture<SendResult<String, Task>> sendTask(Task task) {
        // If no task ID is provided, generate one
        if (task.getTaskId() == null || task.getTaskId().isEmpty()) {
            task.setTaskId(UUID.randomUUID().toString());
        }

        // Set the creation timestamp if not already set
        if (task.getCreatedAt() == 0) {
            task.setCreatedAt(System.currentTimeMillis());
        }

        log.info("Producing task: id={}, type={}, priority={} to topic '{}'",
                task.getTaskId(), task.getTaskType(), task.getPriority(), tasksTopic);

        // Send the task to Kafka
        // Parameters: topic, key, value
        // - topic: the destination topic (task-queue)
        // - key: task ID (String) -- determines the partition
        // - value: Task object (serialized to JSON by JsonSerializer)
        CompletableFuture<SendResult<String, Task>> future =
                kafkaTemplate.send(tasksTopic, task.getTaskId(), task);

        // Register callbacks for success/failure logging
        future.whenComplete((result, exception) -> {
            if (exception != null) {
                // =============================================================
                // SEND FAILED
                // =============================================================
                // Possible reasons:
                //   - Broker is down
                //   - Topic does not exist (and auto-create is disabled)
                //   - Serialization error
                //   - Network error
                //   - Producer buffer is full (buffer.memory exceeded)
                log.error("Failed to send task {}: {}", task.getTaskId(), exception.getMessage());
            } else {
                // =============================================================
                // SEND SUCCEEDED
                // =============================================================
                // The record has been acknowledged by the broker.
                // Log the partition and offset for traceability.
                log.info("Task {} sent successfully: topic={}, partition={}, offset={}",
                        task.getTaskId(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    /**
     * Convenience method to create and send a task in one call.
     *
     * Generates a unique task ID and sets the creation timestamp.
     *
     * @param taskType The type of task (e.g., "IMAGE_RESIZE", "EMAIL_SEND")
     * @param payload  Task-specific data
     * @param priority Priority level (1-5)
     * @return CompletableFuture that completes when Kafka acknowledges the record
     */
    public CompletableFuture<SendResult<String, Task>> sendTask(
            String taskType, String payload, int priority) {

        // Create a new Task with a generated ID and current timestamp
        Task task = new Task(
                UUID.randomUUID().toString(),  // Unique task ID
                taskType,                       // Task type
                payload,                        // Task payload
                priority,                       // Priority (1-5)
                System.currentTimeMillis()      // Creation timestamp
        );

        return sendTask(task);
    }
}
