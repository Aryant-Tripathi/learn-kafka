package com.kafka.interceptor;

import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A Kafka ProducerInterceptor that logs metadata and adds tracing headers.
 *
 * This interceptor demonstrates:
 * 1. Adding tracing headers (correlation-id, send-timestamp) in onSend()
 * 2. Logging acknowledgment results and latency in onAcknowledgement()
 * 3. Tracking send count and average latency with thread-safe counters
 *
 * Interceptor lifecycle:
 * - configure() : Called once when the producer is created
 * - onSend()    : Called before serialization for every send() call
 * - onAcknowledgement() : Called when broker acknowledges (or fails) - runs in I/O thread
 * - close()     : Called when the producer is closed
 *
 * Important notes:
 * - onSend() runs in the application thread (the thread that calls producer.send())
 * - onAcknowledgement() runs in the producer's I/O thread - keep it fast!
 * - Interceptors should never throw exceptions (they are swallowed by the producer)
 * - Multiple interceptors can be chained; they execute in the order configured
 *
 * Registration:
 *   props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
 *       "com.kafka.interceptor.ProducerLoggingInterceptor");
 */
public class ProducerLoggingInterceptor implements ProducerInterceptor<String, Object> {

    private static final Logger log = LoggerFactory.getLogger(ProducerLoggingInterceptor.class);

    /** Header name for the correlation ID (UUID). */
    private static final String CORRELATION_ID_HEADER = "correlation-id";

    /** Header name for the send timestamp (epoch millis). */
    private static final String SEND_TIMESTAMP_HEADER = "send-timestamp";

    // Thread-safe counters for metrics
    private final AtomicLong totalSendCount = new AtomicLong(0);
    private final AtomicLong successCount = new AtomicLong(0);
    private final AtomicLong failureCount = new AtomicLong(0);
    private final AtomicLong totalLatencyMs = new AtomicLong(0);

    /**
     * Called once when the producer is created.
     * Read any custom configuration here.
     */
    @Override
    public void configure(Map<String, ?> configs) {
        log.info("ProducerLoggingInterceptor configured");
    }

    /**
     * Called before serialization for every message.
     *
     * This is your chance to:
     * - Modify the record (add headers, change value, etc.)
     * - Log outgoing messages
     * - Update metrics
     *
     * IMPORTANT: The record returned from this method is what gets serialized and sent.
     * You can return a completely new ProducerRecord if needed.
     *
     * @param record the original record from the application
     * @return the (possibly modified) record to be serialized and sent
     */
    @Override
    public ProducerRecord<String, Object> onSend(ProducerRecord<String, Object> record) {
        long sendCount = totalSendCount.incrementAndGet();

        // Generate a unique correlation ID for tracing this message
        // across producer -> broker -> consumer
        String correlationId = UUID.randomUUID().toString();

        // Add tracing headers to the record
        // Headers survive the entire Kafka pipeline and are available to consumers
        record.headers().add(CORRELATION_ID_HEADER,
                correlationId.getBytes(StandardCharsets.UTF_8));
        record.headers().add(SEND_TIMESTAMP_HEADER,
                String.valueOf(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8));

        log.info("[Interceptor] onSend #{}: topic={}, key={}, correlationId={}",
                sendCount, record.topic(), record.key(), correlationId);

        // Return the modified record - this is what gets serialized
        return record;
    }

    /**
     * Called when the broker acknowledges (or the send fails).
     *
     * IMPORTANT: This runs in the producer's I/O thread!
     * - Keep this method fast (no blocking I/O, no heavy computation)
     * - Exceptions thrown here are logged but swallowed
     * - metadata is null if the send failed; exception is null if it succeeded
     *
     * @param metadata  record metadata (topic, partition, offset) - null on failure
     * @param exception the error if send failed - null on success
     */
    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            // Send failed
            long failures = failureCount.incrementAndGet();
            log.error("[Interceptor] Send FAILED (total failures={}): {}",
                    failures, exception.getMessage());
        } else {
            // Send succeeded
            long successes = successCount.incrementAndGet();

            // Calculate the time from send to acknowledgment
            // Note: metadata.timestamp() is the broker-assigned timestamp
            long latencyMs = System.currentTimeMillis() - metadata.timestamp();
            totalLatencyMs.addAndGet(Math.max(0, latencyMs));

            log.info("[Interceptor] Send SUCCESS #{}: topic={}, partition={}, offset={}, latency=~{}ms",
                    successes, metadata.topic(), metadata.partition(),
                    metadata.offset(), latencyMs);
        }
    }

    /**
     * Called when the producer is closed.
     * Log final metrics summary.
     */
    @Override
    public void close() {
        long total = totalSendCount.get();
        long successes = successCount.get();
        long failures = failureCount.get();
        long avgLatency = successes > 0 ? totalLatencyMs.get() / successes : 0;

        log.info("[Interceptor] CLOSED - Summary: total={}, success={}, failed={}, avgLatency={}ms",
                total, successes, failures, avgLatency);
    }

    // -------------------------------------------------------------------------
    // Public getters for metrics (useful for exposing via REST or actuator)
    // -------------------------------------------------------------------------

    public long getTotalSendCount() {
        return totalSendCount.get();
    }

    public long getSuccessCount() {
        return successCount.get();
    }

    public long getFailureCount() {
        return failureCount.get();
    }

    /**
     * Returns the average send latency in milliseconds.
     * Returns 0 if no successful sends have been recorded.
     */
    public long getAverageLatencyMs() {
        long successes = successCount.get();
        return successes > 0 ? totalLatencyMs.get() / successes : 0;
    }
}
