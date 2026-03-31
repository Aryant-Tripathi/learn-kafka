package com.kafka.shareconsumers.consumer;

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
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * =============================================================================
 * BasicShareConsumer - Core Share Consumer Implementation
 * =============================================================================
 *
 * This class demonstrates the fundamental pattern for using KafkaShareConsumer
 * in a Spring Boot application.
 *
 * WHY WE MANAGE THE LIFECYCLE MANUALLY:
 * ======================================
 * Spring Kafka's @KafkaListener creates and manages KafkaConsumer instances
 * automatically. But there is no @ShareKafkaListener (yet). So we must:
 *   1. Create the KafkaShareConsumer ourselves (using Properties from config)
 *   2. Run the poll loop in a background thread
 *   3. Handle shutdown gracefully
 *
 * ARCHITECTURE:
 * =============
 *   @PostConstruct (app starts)
 *     → Create N KafkaShareConsumer instances (one per thread)
 *     → Each consumer subscribes to the topic
 *     → Each consumer runs a poll loop in its own thread
 *
 *   Poll Loop (per thread):
 *     → shareConsumer.poll(timeout) → returns records
 *     → For each record: process it and acknowledge
 *     → Repeat until shutdown
 *
 *   @PreDestroy (app stops)
 *     → Set running = false (signals threads to exit)
 *     → Close all KafkaShareConsumer instances
 *     → Shutdown the thread pool
 *
 * THREAD SAFETY:
 * ==============
 * Each thread gets its OWN KafkaShareConsumer instance. A single
 * KafkaShareConsumer is NOT thread-safe (same as KafkaConsumer).
 * Never share a KafkaShareConsumer across threads.
 *
 * All instances join the SAME share group (same group.id + group.type=share),
 * so records are distributed across all of them.
 */
@Component
public class BasicShareConsumer {

    private static final Logger log = LoggerFactory.getLogger(BasicShareConsumer.class);

    // =========================================================================
    // Dependencies and Configuration
    // =========================================================================

    /**
     * Share consumer properties created by ShareConsumerConfig.
     * Contains bootstrap.servers, group.id, group.type=share, deserializers, etc.
     * Each consumer thread gets its own KafkaShareConsumer instance created
     * from a copy of these properties.
     */
    private final Properties shareConsumerProperties;

    /**
     * The Kafka topic to subscribe to.
     * Injected from app.kafka.topics.tasks in application.yml.
     */
    @Value("${app.kafka.topics.tasks}")
    private String topic;

    /**
     * Number of consumer threads to start.
     * Injected from app.kafka.share-group.consumer-count in application.yml.
     *
     * IMPORTANT: In share groups, this can be ANY number. Unlike consumer groups,
     * you are NOT limited by the partition count. You can have 100 consumers
     * on a topic with 3 partitions.
     */
    @Value("${app.kafka.share-group.consumer-count}")
    private int consumerCount;

    // =========================================================================
    // Internal State
    // =========================================================================

    /**
     * Thread pool for running consumer threads.
     * We use a fixed thread pool with one thread per consumer.
     */
    private ExecutorService executorService;

    /**
     * Flag to signal consumer threads to stop.
     * AtomicBoolean is used for thread-safe visibility across threads.
     * When set to false, all poll loops will exit on their next iteration.
     */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Counter for total records processed across all consumer threads.
     * AtomicLong ensures thread-safe increment from multiple threads.
     */
    private final AtomicLong totalProcessed = new AtomicLong(0);

    // =========================================================================
    // Constructor
    // =========================================================================

    /**
     * Constructor injection of the share consumer properties.
     *
     * @Qualifier("shareConsumerProperties") is needed because Spring might have
     * other Properties beans. This ensures we get the one created by
     * ShareConsumerConfig specifically for share consumers.
     */
    public BasicShareConsumer(@Qualifier("shareConsumerProperties") Properties shareConsumerProperties) {
        this.shareConsumerProperties = shareConsumerProperties;
    }

    // =========================================================================
    // Lifecycle: Start
    // =========================================================================

    /**
     * Called by Spring after the bean is fully initialized (all @Value fields injected).
     *
     * Creates and starts N consumer threads, each with its own KafkaShareConsumer.
     *
     * WHY @PostConstruct AND NOT @EventListener(ApplicationReadyEvent)?
     * Either works. @PostConstruct runs during bean initialization (slightly earlier).
     * For production, you might prefer ApplicationReadyEvent to ensure all beans
     * are ready before starting consumers. For this demo, @PostConstruct is simpler.
     */
    @PostConstruct
    public void start() {
        log.info("============================================================");
        log.info("Starting {} BasicShareConsumer threads for topic '{}'", consumerCount, topic);
        log.info("Share group ID: {}", shareConsumerProperties.getProperty("group.id"));
        log.info("============================================================");

        // Set the running flag BEFORE starting threads
        running.set(true);

        // Create a fixed thread pool with one thread per consumer
        executorService = Executors.newFixedThreadPool(consumerCount);

        // Start each consumer thread
        for (int i = 0; i < consumerCount; i++) {
            // Each thread gets a unique consumer ID for logging
            final int consumerId = i + 1;

            // Submit the consumer runnable to the thread pool
            executorService.submit(() -> runConsumer(consumerId));
        }
    }

    // =========================================================================
    // Consumer Poll Loop
    // =========================================================================

    /**
     * The main consumer loop. Runs in a background thread.
     *
     * Each invocation of this method:
     *   1. Creates a NEW KafkaShareConsumer instance (one per thread)
     *   2. Subscribes to the topic
     *   3. Enters a poll loop that runs until running=false
     *   4. Closes the consumer on exit
     *
     * THE POLL LOOP:
     *   while (running) {
     *       records = shareConsumer.poll(1 second);
     *       for each record:
     *           try { process(record); acknowledge(ACCEPT); }
     *           catch { acknowledge(RELEASE); }
     *   }
     *
     * POLL TIMEOUT (1000ms):
     *   poll() blocks for up to 1 second waiting for records. If no records
     *   are available, it returns an empty ConsumerRecords. The 1-second
     *   timeout also serves as the "check interval" for the running flag --
     *   after each poll(), we check if running is still true.
     *
     * @param consumerId A unique ID for this consumer thread (for logging)
     */
    private void runConsumer(int consumerId) {
        log.info("[Consumer-{}] Starting share consumer thread", consumerId);

        // =====================================================================
        // Step 1: Create a new KafkaShareConsumer instance
        // =====================================================================
        // IMPORTANT: Each thread MUST have its own instance.
        // KafkaShareConsumer is NOT thread-safe.
        //
        // We create a copy of the properties so each consumer can have
        // a unique client.id (useful for monitoring and debugging).
        Properties props = new Properties();
        props.putAll(shareConsumerProperties);

        // Set a unique client.id for this consumer thread.
        // This appears in broker logs and JMX metrics, making it easy to
        // identify which consumer thread is doing what.
        props.put("client.id", "share-consumer-" + consumerId);

        // Create the KafkaShareConsumer.
        // This is the new class from KIP-932 -- it is NOT KafkaConsumer.
        // The constructor reads group.type=share from props and sets up
        // the share group protocol accordingly.
        try (KafkaShareConsumer<String, String> shareConsumer = new KafkaShareConsumer<>(props)) {

            // =================================================================
            // Step 2: Subscribe to the topic
            // =================================================================
            // Unlike traditional consumers, share consumers do NOT get assigned
            // specific partitions. subscribe() tells the broker "I want records
            // from this topic" and the broker distributes records from ALL
            // partitions to this consumer.
            //
            // You CANNOT use assign() with share consumers (it will throw an
            // exception). Share groups always use subscribe().
            shareConsumer.subscribe(Collections.singletonList(topic));
            log.info("[Consumer-{}] Subscribed to topic '{}'", consumerId, topic);

            // =================================================================
            // Step 3: Enter the poll loop
            // =================================================================
            while (running.get()) {

                // poll() fetches records from the broker.
                // - Records returned are in the ACQUIRED state (locked to this consumer)
                // - The broker will NOT give these same records to other consumers
                //   (until the lock expires)
                // - The timeout (1000ms) is how long to wait if no records are available
                ConsumerRecords<String, String> records = shareConsumer.poll(
                        Duration.ofMillis(1000)
                );

                // Process each record
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // =================================================
                        // Process the record
                        // =================================================
                        // In this basic consumer, "processing" is just logging.
                        // In a real application, this would be your business logic.
                        log.info("[Consumer-{}] Received: topic={}, partition={}, offset={}, key={}, value={}",
                                consumerId,
                                record.topic(),
                                record.partition(),
                                record.offset(),
                                record.key(),
                                record.value());

                        // =================================================
                        // Acknowledge the record: ACCEPT
                        // =================================================
                        // acknowledge(record) is shorthand for
                        // acknowledge(record, AcknowledgeType.ACCEPT).
                        //
                        // This tells the broker: "I successfully processed
                        // this record. Move it to Acknowledged state.
                        // Do not deliver it to any other consumer."
                        //
                        // The ack is batched internally and sent to the broker
                        // on the next poll() call (or on close()).
                        shareConsumer.acknowledge(record, AcknowledgeType.ACCEPT);

                        // Increment our processed counter
                        totalProcessed.incrementAndGet();

                    } catch (Exception e) {
                        // =================================================
                        // Handle processing failure: RELEASE
                        // =================================================
                        // If processing fails, we RELEASE the record.
                        // This moves it back to Available state so another
                        // consumer can try processing it.
                        //
                        // The delivery count is incremented. If it exceeds
                        // share.group.max.delivery.count, the broker will
                        // archive the record automatically.
                        log.error("[Consumer-{}] Failed to process record at offset {}. " +
                                        "Releasing for redelivery. Error: {}",
                                consumerId, record.offset(), e.getMessage());

                        shareConsumer.acknowledge(record, AcknowledgeType.RELEASE);
                    }
                }
            }
        } catch (Exception e) {
            // If the consumer encounters a fatal error (e.g., broker down,
            // authentication failure), log it and exit the thread.
            // In production, you might want to implement retry logic or
            // alert monitoring.
            log.error("[Consumer-{}] Fatal error in share consumer: {}",
                    consumerId, e.getMessage(), e);
        }

        log.info("[Consumer-{}] Share consumer thread stopped. Total records processed by all threads: {}",
                consumerId, totalProcessed.get());
    }

    // =========================================================================
    // Lifecycle: Shutdown
    // =========================================================================

    /**
     * Called by Spring when the application is shutting down.
     *
     * Graceful shutdown sequence:
     *   1. Set running=false → consumer threads will exit after their current poll()
     *   2. Shutdown the thread pool → no new tasks accepted
     *   3. Wait for threads to finish → allows in-flight records to be acknowledged
     *   4. Force shutdown if threads don't stop within timeout
     *
     * WHY GRACEFUL SHUTDOWN MATTERS:
     * When a share consumer closes without acknowledging in-flight records,
     * those records' locks will eventually time out and the broker will
     * return them to Available state for redelivery. This is safe (at-least-once)
     * but wastes broker resources and causes unnecessary reprocessing.
     *
     * A graceful shutdown allows the consumer to:
     *   - Finish processing the current batch of records
     *   - Send acknowledgments for processed records
     *   - Close the KafkaShareConsumer (which flushes pending acks)
     */
    @PreDestroy
    public void stop() {
        log.info("============================================================");
        log.info("Stopping BasicShareConsumer threads...");
        log.info("============================================================");

        // Signal all consumer threads to stop
        running.set(false);

        if (executorService != null) {
            // Initiate orderly shutdown: no new tasks, finish existing ones
            executorService.shutdown();

            try {
                // Wait up to 30 seconds for consumer threads to finish
                // This gives them time to:
                //   - Complete current poll() timeout (up to 1 second)
                //   - Acknowledge remaining records
                //   - Close the KafkaShareConsumer
                if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
                    log.warn("Consumer threads did not terminate within 30 seconds. Forcing shutdown.");

                    // Force shutdown: interrupt all threads
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                // If we're interrupted while waiting, force shutdown
                executorService.shutdownNow();

                // Restore the interrupted status (best practice)
                Thread.currentThread().interrupt();
            }
        }

        log.info("BasicShareConsumer stopped. Total records processed: {}", totalProcessed.get());
    }

    // =========================================================================
    // Public Accessors (for monitoring via REST API)
    // =========================================================================

    /**
     * Returns the total number of records processed across all consumer threads.
     * Used by ShareConsumerController to expose processing status.
     */
    public long getTotalProcessed() {
        return totalProcessed.get();
    }

    /**
     * Returns whether the consumer threads are currently running.
     */
    public boolean isRunning() {
        return running.get();
    }
}
