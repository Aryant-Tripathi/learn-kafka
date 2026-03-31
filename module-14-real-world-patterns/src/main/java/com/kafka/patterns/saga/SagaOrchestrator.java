package com.kafka.patterns.saga;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Saga Orchestrator - Coordinates distributed transactions across multiple services.
 *
 * THE PROBLEM:
 * In a microservices architecture, a single business operation (e.g., "place an order")
 * may span multiple services:
 *   1. Order Service: Create the order
 *   2. Payment Service: Charge the customer
 *   3. Inventory Service: Reserve the items
 *
 * You cannot use a distributed transaction (2PC) because:
 * - It creates tight coupling between services
 * - It reduces availability (all services must be up simultaneously)
 * - It does not scale well
 *
 * THE SAGA SOLUTION:
 * Instead of one distributed transaction, use a SAGA: a sequence of local
 * transactions, each in its own service. If any step fails, execute
 * COMPENSATING TRANSACTIONS for all previously completed steps (in reverse order).
 *
 * THIS IMPLEMENTATION:
 * A simplified orchestrator that demonstrates the pattern with local method calls.
 * In production, each step would communicate via Kafka messages:
 *
 *   Orchestrator -> "payment-commands" topic -> Payment Service
 *   Payment Service -> "saga-replies" topic -> Orchestrator
 *
 * SAGA STATES:
 *   STARTED     -> Saga initiated
 *   EXECUTING   -> Steps are being executed
 *   COMPLETED   -> All steps succeeded
 *   COMPENSATING -> A step failed, compensation in progress
 *   COMPENSATED -> All compensations completed (saga failed gracefully)
 *   FAILED      -> Compensation failed (requires manual intervention!)
 *
 * PRODUCTION ENHANCEMENTS:
 * 1. Persist saga state to survive orchestrator restarts
 * 2. Add timeouts for each step (what if a service never replies?)
 * 3. Add retries with exponential backoff for transient failures
 * 4. Use Kafka topics for command/reply communication
 * 5. Add a dead letter mechanism for permanently failed sagas
 * 6. Add metrics: saga duration, success/failure rate, compensation rate
 */
@Component
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);

    // The ordered list of saga steps
    private final List<OrderSagaStep> steps;

    /**
     * Initializes the orchestrator with the saga steps.
     *
     * Steps are defined inline here for simplicity. In production, steps
     * would be separate Spring beans injected via constructor injection.
     *
     * The order of steps matters:
     * 1. CreateOrder   - First, create the order record
     * 2. ProcessPayment - Then, charge the customer
     * 3. ReserveInventory - Finally, reserve the items
     *
     * Compensation happens in REVERSE order:
     * 3. ReleaseInventory  - Release reserved items
     * 2. RefundPayment     - Refund the charge
     * 1. CancelOrder       - Cancel the order
     */
    public SagaOrchestrator() {
        this.steps = new ArrayList<>();

        // Step 1: Create Order
        steps.add(new OrderSagaStep() {
            @Override
            public boolean execute(String orderId, double amount) {
                log.info("[SAGA STEP] Creating order: orderId={}", orderId);
                // In production: send CreateOrder command to Order Service via Kafka
                // Simulate: always succeeds
                log.info("[SAGA STEP] Order created successfully: orderId={}", orderId);
                return true;
            }

            @Override
            public void compensate(String orderId, double amount) {
                log.info("[SAGA COMPENSATE] Cancelling order: orderId={}", orderId);
                // In production: send CancelOrder command to Order Service via Kafka
                log.info("[SAGA COMPENSATE] Order cancelled: orderId={}", orderId);
            }

            @Override
            public String getStepName() {
                return "CreateOrder";
            }
        });

        // Step 2: Process Payment
        steps.add(new OrderSagaStep() {
            @Override
            public boolean execute(String orderId, double amount) {
                log.info("[SAGA STEP] Processing payment: orderId={}, amount={}", orderId, amount);

                // Simulate payment failure for negative amounts (for testing)
                if (amount < 0) {
                    log.error("[SAGA STEP] Payment FAILED: negative amount: {}", amount);
                    return false;
                }

                // In production: send ProcessPayment command to Payment Service via Kafka
                // Wait for PaymentCompleted/PaymentFailed reply on saga-replies topic
                log.info("[SAGA STEP] Payment processed successfully: orderId={}", orderId);
                return true;
            }

            @Override
            public void compensate(String orderId, double amount) {
                log.info("[SAGA COMPENSATE] Refunding payment: orderId={}, amount={}", orderId, amount);
                // In production: send RefundPayment command to Payment Service via Kafka
                log.info("[SAGA COMPENSATE] Payment refunded: orderId={}", orderId);
            }

            @Override
            public String getStepName() {
                return "ProcessPayment";
            }
        });

        // Step 3: Reserve Inventory
        steps.add(new OrderSagaStep() {
            @Override
            public boolean execute(String orderId, double amount) {
                log.info("[SAGA STEP] Reserving inventory: orderId={}", orderId);
                // In production: send ReserveInventory command to Inventory Service via Kafka
                log.info("[SAGA STEP] Inventory reserved successfully: orderId={}", orderId);
                return true;
            }

            @Override
            public void compensate(String orderId, double amount) {
                log.info("[SAGA COMPENSATE] Releasing inventory: orderId={}", orderId);
                // In production: send ReleaseInventory command to Inventory Service via Kafka
                log.info("[SAGA COMPENSATE] Inventory released: orderId={}", orderId);
            }

            @Override
            public String getStepName() {
                return "ReserveInventory";
            }
        });
    }

    /**
     * Executes the saga for placing an order.
     *
     * This is the main orchestration method. It:
     * 1. Executes each step in order
     * 2. If all steps succeed, returns success
     * 3. If any step fails, compensates all previously completed steps in reverse order
     *
     * @param orderId The order ID to process
     * @param amount  The order amount
     * @return A result map indicating success/failure and saga details
     */
    public Map<String, Object> executeSaga(String orderId, double amount) {
        log.info("========== SAGA STARTED: orderId={}, amount={} ==========", orderId, amount);

        List<OrderSagaStep> completedSteps = new ArrayList<>();

        // Execute steps in order
        for (OrderSagaStep step : steps) {
            log.info("Executing saga step: {}", step.getStepName());

            boolean success = step.execute(orderId, amount);

            if (success) {
                completedSteps.add(step);
                log.info("Saga step completed: {}", step.getStepName());
            } else {
                // Step failed! Begin compensation.
                log.error("Saga step FAILED: {}. Starting compensation...", step.getStepName());

                compensate(completedSteps, orderId, amount);

                log.info("========== SAGA COMPENSATED: orderId={} ==========", orderId);
                return Map.of(
                        "orderId", orderId,
                        "status", "COMPENSATED",
                        "failedStep", step.getStepName(),
                        "compensatedSteps", completedSteps.stream()
                                .map(OrderSagaStep::getStepName)
                                .toList(),
                        "message", "Saga failed at step '" + step.getStepName() +
                                "'. All previous steps have been compensated."
                );
            }
        }

        // All steps succeeded
        log.info("========== SAGA COMPLETED: orderId={} ==========", orderId);
        return Map.of(
                "orderId", orderId,
                "status", "COMPLETED",
                "completedSteps", steps.stream()
                        .map(OrderSagaStep::getStepName)
                        .toList(),
                "message", "All saga steps completed successfully."
        );
    }

    /**
     * Compensates completed steps in REVERSE order.
     *
     * When a saga step fails, we must undo all previously completed steps.
     * Compensation happens in reverse order because later steps may depend
     * on the results of earlier steps.
     *
     * Example:
     *   Step 1: CreateOrder    (completed)
     *   Step 2: ProcessPayment (completed)
     *   Step 3: ReserveInventory (FAILED)
     *
     *   Compensate Step 2: RefundPayment   (reverse of ProcessPayment)
     *   Compensate Step 1: CancelOrder     (reverse of CreateOrder)
     *
     * IMPORTANT: Compensation must always succeed. If a compensation step
     * fails, we log the error and continue compensating the remaining steps.
     * In production, failed compensations would be retried and eventually
     * escalated for manual resolution.
     *
     * @param completedSteps Steps that completed successfully (to be compensated)
     * @param orderId        The order ID
     * @param amount         The order amount
     */
    private void compensate(List<OrderSagaStep> completedSteps, String orderId, double amount) {
        log.info("Compensating {} completed steps in reverse order...", completedSteps.size());

        // Reverse the list to compensate in reverse order
        List<OrderSagaStep> reversed = new ArrayList<>(completedSteps);
        Collections.reverse(reversed);

        for (OrderSagaStep step : reversed) {
            try {
                log.info("Compensating step: {}", step.getStepName());
                step.compensate(orderId, amount);
                log.info("Compensation completed: {}", step.getStepName());
            } catch (Exception e) {
                // Compensation SHOULD NOT fail, but if it does, log and continue.
                // In production: retry with backoff, then escalate to manual resolution.
                log.error("CRITICAL: Compensation FAILED for step: {}. Error: {}. " +
                                "Manual intervention required!",
                        step.getStepName(), e.getMessage(), e);
            }
        }
    }
}
