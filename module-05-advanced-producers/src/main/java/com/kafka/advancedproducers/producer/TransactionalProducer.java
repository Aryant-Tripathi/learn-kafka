package com.kafka.advancedproducers.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Demonstrates the Transactional Producer pattern.
 *
 * TRANSACTIONAL PRODUCERS solve three problems that idempotent producers cannot:
 *
 * 1. ATOMIC MULTI-PARTITION WRITES
 *    Send messages to multiple topics/partitions as a single atomic unit.
 *    Either ALL messages are committed or NONE are visible to consumers.
 *
 * 2. CROSS-SESSION DEDUPLICATION
 *    Idempotent producers get a new PID on restart, losing dedup state.
 *    Transactional producers use a persistent transactional.id that survives restarts.
 *    The Transaction Coordinator fences (invalidates) the old producer instance.
 *
 * 3. EXACTLY-ONCE SEMANTICS (EOS)
 *    By including consumer offset commits in the same transaction as output messages
 *    (via sendOffsetsToTransaction), you get exactly-once processing guarantees.
 *
 * TWO PATTERNS FOR TRANSACTIONS:
 *
 * Pattern 1: PROGRAMMATIC (executeInTransaction)
 *   - Explicit control over transaction boundaries
 *   - Lambda-based: return value = commit, exception = abort
 *   - Best for simple, self-contained transactional operations
 *
 * Pattern 2: DECLARATIVE (@Transactional)
 *   - Spring-managed transaction lifecycle
 *   - Method return = commit, unchecked exception = abort
 *   - Best when integrating with other Spring transaction managers
 *   - Requires KafkaTransactionManager bean (see TransactionalProducerConfig)
 */
@Component
public class TransactionalProducer {

    private static final Logger log = LoggerFactory.getLogger(TransactionalProducer.class);

    private final KafkaTemplate<String, String> transactionalKafkaTemplate;

    @Value("${kafka.transactional.topics.orders:orders-topic}")
    private String ordersTopic;

    @Value("${kafka.transactional.topics.notifications:notifications-topic}")
    private String notificationsTopic;

    public TransactionalProducer(KafkaTemplate<String, String> transactionalKafkaTemplate) {
        this.transactionalKafkaTemplate = transactionalKafkaTemplate;
    }

    /**
     * Pattern 1: Programmatic transaction using executeInTransaction().
     *
     * HOW IT WORKS:
     * 1. KafkaTemplate begins a Kafka transaction
     * 2. The lambda executes, sending messages within the transaction
     * 3. If the lambda returns normally, the transaction is COMMITTED
     * 4. If the lambda throws an exception, the transaction is ABORTED
     *
     * WHAT HAPPENS UNDER THE HOOD:
     * - initTransactions() is called once (on first use)
     * - beginTransaction() creates a new transaction
     * - Each send() registers the target partition with the Transaction Coordinator
     * - commitTransaction() writes COMMIT markers to all involved partitions
     * - Consumers with read_committed see the messages only after COMMIT markers
     *
     * ATOMICITY GUARANTEE:
     * If sending to the notifications topic fails, the order message is also
     * rolled back. Consumers with isolation.level=read_committed will never
     * see a partial result.
     *
     * @param orderId       The order identifier (used as message key)
     * @param orderData     The order payload
     * @param notification  The notification payload
     * @return true if the transaction committed successfully
     */
    public boolean sendAtomically(String orderId, String orderData, String notification) {
        log.info("Starting atomic transaction for order: {}", orderId);

        try {
            Boolean result = transactionalKafkaTemplate.executeInTransaction(operations -> {
                // Send order to orders topic
                log.info("Sending order to {}: key={}", ordersTopic, orderId);
                operations.send(ordersTopic, orderId, orderData);

                // Send notification to notifications topic
                log.info("Sending notification to {}: key={}", notificationsTopic, orderId);
                operations.send(notificationsTopic, orderId, notification);

                // Returning normally commits the transaction.
                // If we threw an exception here, the transaction would abort.
                log.info("Transaction will commit for order: {}", orderId);
                return true;
            });

            log.info("Transaction committed successfully for order: {}", orderId);
            return result != null && result;

        } catch (Exception e) {
            // The transaction was aborted. No messages are visible to consumers.
            log.error("Transaction aborted for order: {}. Error: {}", orderId, e.getMessage());
            return false;
        }
    }

    /**
     * Pattern 2: Declarative transaction using Spring's @Transactional.
     *
     * HOW IT WORKS:
     * 1. Spring's TransactionInterceptor detects the @Transactional annotation
     * 2. It uses KafkaTransactionManager to begin a Kafka transaction
     * 3. The method body executes within the transaction
     * 4. On normal return: transaction COMMITS
     * 5. On unchecked exception: transaction ABORTS (default behavior)
     *
     * NOTE: The @Transactional annotation specifies "kafkaTransactionManager"
     * to distinguish from database transaction managers (if any exist).
     *
     * @param orderId       The order identifier
     * @param orderData     The order payload
     * @param notification  The notification payload
     */
    @Transactional("kafkaTransactionManager")
    public void sendWithDeclarativeTransaction(
            String orderId, String orderData, String notification) {

        log.info("Declarative transaction started for order: {}", orderId);

        // Both sends are within the same transaction
        transactionalKafkaTemplate.send(ordersTopic, orderId, orderData);
        transactionalKafkaTemplate.send(notificationsTopic, orderId, notification);

        // Transaction commits when this method returns normally.
        // If any RuntimeException is thrown, the transaction aborts.
        log.info("Declarative transaction will commit for order: {}", orderId);
    }

    /**
     * Demonstrates transaction abort on failure.
     *
     * This method deliberately throws an exception after the first send
     * to show that the transaction aborts and no messages are visible.
     *
     * USE THIS FOR TESTING: Consume both topics with read_committed and
     * verify that NO messages appear from this call.
     *
     * @param orderId   The order identifier
     * @param orderData The order payload
     */
    public void sendWithAbort(String orderId, String orderData) {
        log.info("Starting transaction that will be aborted for order: {}", orderId);

        try {
            transactionalKafkaTemplate.executeInTransaction(operations -> {
                // This message is written to the log but NOT committed
                operations.send(ordersTopic, orderId, orderData);
                log.info("Order sent (uncommitted) for: {}", orderId);

                // Simulate a failure -- this aborts the entire transaction
                throw new RuntimeException(
                        "Simulated failure: notification service unavailable");
            });
        } catch (Exception e) {
            log.warn("Transaction aborted as expected: {}", e.getMessage());
            // The order message above will NOT be visible to read_committed consumers
        }
    }
}
