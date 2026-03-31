package com.kafka.advancedconsumers.handler;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.classify.BinaryExceptionClassifier;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Custom error handler that classifies exceptions and applies appropriate strategies.
 *
 * ERROR HANDLING STRATEGY:
 *
 * 1. NON-RETRIABLE EXCEPTIONS (go straight to DLT):
 *    - NullPointerException: Programming bug, retrying won't help
 *    - ClassCastException: Type mismatch, data issue
 *    - IllegalArgumentException: Bad data format
 *    - DeserializationException: Poison pill, cannot parse the message
 *
 * 2. RETRIABLE EXCEPTIONS (retry with exponential backoff):
 *    - All other exceptions are assumed to be transient
 *    - Examples: TimeoutException, ConnectException, IOExceptions
 *    - Retried up to 3 times with exponential backoff (1s, 2s, 4s)
 *
 * 3. AFTER RETRY EXHAUSTION:
 *    - Message is sent to Dead Letter Topic via DeadLetterPublishingRecoverer
 *    - Original consumer continues processing the next record
 *
 * WHY EXTEND DefaultErrorHandler?
 * DefaultErrorHandler provides built-in support for:
 * - Configurable backoff between retries
 * - Exception classification (retriable vs non-retriable)
 * - Dead letter publishing via a Recoverer
 * - Integration with Spring Kafka's listener container
 *
 * We extend it to add custom logging and metrics.
 */
public class CustomErrorHandler extends DefaultErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(CustomErrorHandler.class);

    /**
     * Creates the error handler with exponential backoff and DLT recovery.
     *
     * Configuration:
     * - Initial backoff: 1000ms (1 second)
     * - Multiplier: 2.0 (each retry doubles the wait)
     * - Max backoff: 10000ms (10 seconds, caps the exponential growth)
     * - Max retries: 3 attempts before sending to DLT
     *
     * @param recoverer The DLT publisher to use when retries are exhausted
     */
    public CustomErrorHandler(DeadLetterPublishingRecoverer recoverer) {
        // Configure exponential backoff: 1s -> 2s -> 4s -> DLT
        super(recoverer, createBackOff());

        // --- Configure non-retriable exceptions ---
        // These exceptions go directly to DLT without any retry.
        // Retrying a NullPointerException or ClassCastException is pointless
        // because the same input will always produce the same error.
        addNotRetryableExceptions(
                NullPointerException.class,
                ClassCastException.class,
                IllegalArgumentException.class
        );

        log.info("CustomErrorHandler initialized: backoff=1s-2s-4s, maxRetries=3, " +
                "nonRetriable=[NullPointerException, ClassCastException, IllegalArgumentException]");
    }

    /**
     * Creates the exponential backoff configuration.
     *
     * The backoff sequence will be: 1000ms -> 2000ms -> 4000ms
     * After the 3rd retry fails, the message goes to DLT.
     *
     * Note: maxElapsedTime is set to limit total retry duration.
     * With 3 retries and 1s+2s+4s = 7s total backoff, we set
     * maxElapsedTime to 15s to allow some headroom.
     */
    private static ExponentialBackOff createBackOff() {
        ExponentialBackOff backOff = new ExponentialBackOff();
        backOff.setInitialInterval(1000L);   // First retry after 1 second
        backOff.setMultiplier(2.0);          // Double each time
        backOff.setMaxInterval(10000L);      // Cap at 10 seconds
        backOff.setMaxElapsedTime(15000L);   // Total retry window: 15 seconds
        return backOff;
    }

    /**
     * Called when a record fails processing.
     *
     * This override adds structured logging before delegating to the parent.
     * In production, you would also increment metrics counters here.
     *
     * The parent (DefaultErrorHandler) will:
     * 1. Check if the exception is non-retriable -> send to DLT immediately
     * 2. Otherwise, apply backoff and redeliver the record
     * 3. After max retries, send to DLT via the recoverer
     */
    @Override
    public boolean handleOne(Exception thrownException, ConsumerRecord<?, ?> record,
                             Consumer<?, ?> consumer, MessageListenerContainer container) {

        // Log error details for monitoring and debugging
        log.error("Error processing record: topic={}, partition={}, offset={}, " +
                        "key={}, exceptionType={}, message={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                thrownException.getClass().getSimpleName(),
                thrownException.getMessage());

        // In production, increment metrics:
        // meterRegistry.counter("kafka.consumer.errors",
        //     "topic", record.topic(),
        //     "exception", thrownException.getClass().getSimpleName()
        // ).increment();

        // Delegate to parent for retry/DLT logic
        return super.handleOne(thrownException, record, consumer, container);
    }
}
