package com.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * =============================================================================
 * ConsumerGroupDemo - Visualizing Consumer Group Behavior
 * =============================================================================
 *
 * This class demonstrates how Kafka distributes partitions among consumers
 * within the same consumer group.
 *
 * CONSUMER GROUP FUNDAMENTALS:
 *
 *   A consumer group is a set of consumers that cooperate to consume a topic.
 *   Kafka guarantees that each partition is consumed by exactly ONE consumer
 *   in the group (at any given time).
 *
 *   Topic: module03-group-demo-topic (6 partitions)
 *
 *   Scenario 1: 1 consumer in group -> gets all 6 partitions
 *   Scenario 2: 3 consumers in group -> each gets 2 partitions
 *   Scenario 3: 6 consumers in group -> each gets 1 partition
 *   Scenario 4: 8 consumers in group -> 6 active, 2 idle (no partitions)
 *
 * MULTIPLE GROUPS ON THE SAME TOPIC:
 *
 *   Each consumer group maintains its own offsets independently.
 *   If group-a and group-b both subscribe to the same topic,
 *   BOTH groups receive ALL messages (like a pub-sub fan-out).
 *   Within each group, partitions are still divided among members.
 *
 * HOW THIS DEMO WORKS:
 *
 *   - listener-a1 and listener-a2 are in the SAME group (group-a).
 *     Kafka will split the 6 partitions between them (3 each, roughly).
 *
 *   - listener-b1 is in a DIFFERENT group (group-b).
 *     It receives ALL messages independently of group-a.
 *
 *   Watch the logs to see which listener gets which partitions!
 *
 * REBALANCING:
 *
 *   When a consumer joins or leaves a group, Kafka triggers a rebalance:
 *   1. Group Coordinator (a broker) detects the membership change
 *   2. All consumers in the group are notified
 *   3. Partitions are redistributed according to the assignment strategy
 *   4. Each consumer resumes from its last committed offset
 *
 *   Try stopping and starting this application to see rebalancing in action!
 */
@Component
public class ConsumerGroupDemo {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupDemo.class);

    // =========================================================================
    // Group A - Two consumers sharing the same group
    // =========================================================================

    /**
     * Consumer A1 in group-a.
     * With 6 partitions and 2 consumers in the group, this listener
     * should receive ~3 partitions (depending on the assignment strategy).
     */
    @KafkaListener(
            id = "listener-a1",
            topics = "${app.kafka.topics.group-demo}",
            groupId = "${app.kafka.consumer-groups.group-a}",
            containerFactory = "defaultKafkaListenerContainerFactory",
            // Setting concurrency=1 here overrides the factory default.
            // We use 1 so each @KafkaListener method acts as a single consumer.
            concurrency = "1"
    )
    public void consumerA1(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.info("[Group-A | Consumer-A1] partition={}, offset={}, key={}, value={}",
                record.partition(), record.offset(), record.key(), record.value());

        acknowledgment.acknowledge();
    }

    /**
     * Consumer A2 in group-a.
     * Together with A1, they share the 6 partitions.
     */
    @KafkaListener(
            id = "listener-a2",
            topics = "${app.kafka.topics.group-demo}",
            groupId = "${app.kafka.consumer-groups.group-a}",
            containerFactory = "defaultKafkaListenerContainerFactory",
            concurrency = "1"
    )
    public void consumerA2(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.info("[Group-A | Consumer-A2] partition={}, offset={}, key={}, value={}",
                record.partition(), record.offset(), record.key(), record.value());

        acknowledgment.acknowledge();
    }

    // =========================================================================
    // Group B - Independent consumer group (receives ALL messages)
    // =========================================================================

    /**
     * Consumer B1 in group-b.
     * This is a completely separate consumer group, so it receives ALL
     * messages from the topic independently of group-a.
     *
     * This is the "pub-sub" pattern: multiple groups can independently
     * consume the same topic without affecting each other.
     *
     * Use case examples:
     *   - Group A: Order processing service (processes each order once)
     *   - Group B: Analytics service (also needs every order for reporting)
     *   - Group C: Audit log service (archives every order)
     */
    @KafkaListener(
            id = "listener-b1",
            topics = "${app.kafka.topics.group-demo}",
            groupId = "${app.kafka.consumer-groups.group-b}",
            containerFactory = "defaultKafkaListenerContainerFactory",
            concurrency = "1"
    )
    public void consumerB1(
            ConsumerRecord<String, String> record,
            Acknowledgment acknowledgment) {

        log.info("[Group-B | Consumer-B1] partition={}, offset={}, key={}, value={}",
                record.partition(), record.offset(), record.key(), record.value());

        acknowledgment.acknowledge();
    }
}
