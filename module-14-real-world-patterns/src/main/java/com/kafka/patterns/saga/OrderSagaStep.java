package com.kafka.patterns.saga;

/**
 * Interface defining a single step in a Saga.
 *
 * A saga is a sequence of local transactions that together form a distributed
 * transaction. Each step has two operations:
 *
 * 1. execute()    - The forward action (the "do" operation)
 * 2. compensate() - The rollback action (the "undo" operation)
 *
 * SAGA EXECUTION:
 *   Step 1: execute() -> success
 *   Step 2: execute() -> success
 *   Step 3: execute() -> FAILURE!
 *   -- Begin compensation --
 *   Step 2: compensate()  (undo step 2)
 *   Step 1: compensate()  (undo step 1)
 *
 * RULES FOR SAGA STEPS:
 *
 * 1. IDEMPOTENT: Both execute() and compensate() must be safe to call
 *    multiple times. If the orchestrator retries a step, calling execute()
 *    twice should produce the same result as calling it once.
 *
 * 2. COMPENSATABLE: Every execute() must have a corresponding compensate()
 *    that can undo its effects. Note: compensation may not restore the
 *    exact original state (e.g., a refund is not the same as "never charged").
 *
 * 3. RETRIABLE COMPENSATION: compensate() should always succeed eventually.
 *    If compensation fails, the orchestrator should retry (with backoff).
 *    A compensation that permanently fails leaves the system in an
 *    inconsistent state requiring manual intervention.
 *
 * IN THIS EXAMPLE:
 * Steps are simplified as local method calls. In a production system,
 * each step would:
 * - Publish a COMMAND message to a service-specific Kafka topic
 *   (e.g., "payment-commands")
 * - Wait for a REPLY message on a reply Kafka topic
 *   (e.g., "saga-replies")
 * - The reply indicates success or failure
 *
 * Example production step (ProcessPayment):
 *   execute():    Publish {command: "CHARGE", orderId, amount} to "payment-commands"
 *                 Wait for reply on "saga-replies" with correlationId
 *   compensate(): Publish {command: "REFUND", orderId, amount} to "payment-commands"
 *                 Wait for reply on "saga-replies"
 */
public interface OrderSagaStep {

    /**
     * Executes the forward action of this saga step.
     *
     * @param orderId The order ID this saga is processing
     * @param amount  The order amount (used for payment-related steps)
     * @return true if the step succeeded, false if it failed
     */
    boolean execute(String orderId, double amount);

    /**
     * Compensates (undoes) the forward action of this saga step.
     *
     * Called when a later step in the saga fails and we need to roll back
     * all previously completed steps.
     *
     * @param orderId The order ID this saga is processing
     * @param amount  The order amount (used for refund-related compensation)
     */
    void compensate(String orderId, double amount);

    /**
     * Returns the human-readable name of this step (for logging and monitoring).
     *
     * @return Step name (e.g., "CreateOrder", "ProcessPayment", "ReserveInventory")
     */
    String getStepName();
}
