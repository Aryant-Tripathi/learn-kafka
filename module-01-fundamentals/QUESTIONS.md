# Module 01 - Questions, Assignments & Challenges

---

## Part 1: Conceptual Questions

### Q1. What is Apache Kafka? `BEGINNER`

Explain what Apache Kafka is in your own words. How does it differ from a traditional database? How does it differ from a traditional message queue like RabbitMQ?

---

### Q2. Why was Kafka created? `BEGINNER`

Describe the problem at LinkedIn that led to Kafka's creation. What was the "N x N connections" problem, and how does Kafka solve it?

---

### Q3. Topics and Partitions `BEGINNER`

- What is a Kafka topic?
- What is a partition?
- Why does Kafka split topics into partitions?
- Can you change the number of partitions after creating a topic? What are the implications?

---

### Q4. Offsets Explained `BEGINNER`

- What is an offset in Kafka?
- Are offsets global or per-partition?
- If Partition 0 has offset 5 and Partition 1 has offset 5, are they the same message?
- Where does Kafka store consumer offsets?

---

### Q5. Consumer Groups `INTERMEDIATE`

Imagine a topic `orders` with **4 partitions**, and two consumer groups:
- **Group A** has 2 consumers
- **Group B** has 5 consumers

Answer:
1. How are partitions assigned to consumers in Group A?
2. How are partitions assigned to consumers in Group B?
3. Will any consumer in Group B be idle? Why?
4. If a consumer in Group A crashes, what happens?

---

### Q6. Replication Deep Dive `INTERMEDIATE`

- What is the replication factor?
- What is the difference between a leader and a follower replica?
- What is an ISR (In-Sync Replica)?
- If a topic has replication factor 3 and one broker goes down, can producers still write? Can consumers still read?
- What happens if 2 out of 3 brokers go down (with `acks=all`)?

---

### Q7. Kafka vs RabbitMQ `INTERMEDIATE`

You are designing a system with the following requirements:
- Process 500,000 events per second
- Multiple services need to independently read the same events
- Events must be replayable for debugging
- Ordering matters per customer

Which system would you choose and why? Explain your reasoning.

---

### Q8. ZooKeeper vs KRaft `INTERMEDIATE`

- What role did ZooKeeper play in Kafka?
- Why is Kafka moving away from ZooKeeper?
- What is KRaft mode and how does it work?
- How can you tell from a Kafka configuration whether it is running in KRaft mode?

---

### Q9. Message Delivery Semantics `ADVANCED`

Explain the three delivery guarantees in Kafka:
1. At-most-once
2. At-least-once
3. Exactly-once

For each, describe:
- How it is achieved (producer and consumer configuration)
- The trade-off (throughput vs safety)
- A use case where it is appropriate

---

### Q10. Producer Internals `ADVANCED`

Describe the lifecycle of a message from when `kafkaTemplate.send()` is called to when it is persisted on disk:

1. What happens in the producer client?
2. What role does the serializer play?
3. How is the target partition determined?
4. What is the producer buffer and why does batching happen?
5. What does the broker do when it receives the message?
6. How does the `acks` setting affect this flow?

> **Hint**: Think about serialization, partitioning, batching, network send, broker receive, disk write, replication, acknowledgment.

---

## Part 2: Hands-On Assignments

### Assignment 1: Create and Explore Topics `BEGINNER`

**Objective**: Get comfortable with Kafka CLI tools.

**Tasks**:
1. Start Kafka using `docker compose up -d`
2. Create a topic called `student-events` with 4 partitions and replication factor 1
3. Describe the topic and note down: number of partitions, leader broker, replicas
4. List all topics in the cluster
5. Delete the topic and verify it is gone

**Expected Outcome**:
- You should see the topic created with 4 partitions (0, 1, 2, 3)
- Each partition should have Broker 1 as leader (since we only have 1 broker)
- After deletion, the topic should no longer appear in the topic list

**Commands to use**: `kafka-topics.sh --create`, `--describe`, `--list`, `--delete`

---

### Assignment 2: Console Producer and Consumer `BEGINNER`

**Objective**: Send and receive messages using CLI tools.

**Tasks**:
1. Create a topic `chat-room` with 3 partitions
2. Open a terminal and start a console consumer on `chat-room` with `--from-beginning`
3. Open another terminal and start a console producer on `chat-room`
4. Send 10 messages from the producer
5. Observe them arriving at the consumer
6. Stop both, then restart the consumer WITHOUT `--from-beginning` -- do you see old messages?
7. Send 5 more messages and observe

**Expected Outcome**:
- Messages sent by the producer appear in the consumer in real-time
- Without `--from-beginning` and no consumer group, old messages do NOT appear
- New messages (sent after the consumer starts) DO appear

---

### Assignment 3: Produce and Consume with Keys `INTERMEDIATE`

**Objective**: Understand how keys affect partition assignment.

**Tasks**:
1. Create a topic `keyed-messages` with 3 partitions
2. Start a console consumer with `print.key=true` and `print.partition=true`
3. Start a console producer with `parse.key=true` and `key.separator=:`
4. Send messages with keys:
   ```
   user-A:Message 1 from user A
   user-B:Message 1 from user B
   user-A:Message 2 from user A
   user-C:Message 1 from user C
   user-B:Message 2 from user B
   user-A:Message 3 from user A
   ```
5. Observe which partition each message goes to

**Expected Outcome**:
- All messages with key `user-A` should be in the SAME partition
- All messages with key `user-B` should be in the SAME partition
- Messages with the same key maintain their ordering
- Different keys MAY end up in the same or different partitions (hash-based)

---

### Assignment 4: Spring Boot Producer and Consumer `INTERMEDIATE`

**Objective**: Run the Spring Boot application and test the full flow.

**Tasks**:
1. Make sure Kafka is running (`docker compose up -d`)
2. Build and run the module-01 Spring Boot application
3. Use `curl` to send 5 different messages via the REST API
4. Check the application logs for consumer output
5. Send 3 messages with keys and observe partition assignment in the logs
6. Open Kafka UI at `http://localhost:8080` and explore:
   - Find `fundamentals-topic`
   - Check the Messages tab
   - Check the Consumers tab to see your consumer group

**Expected Outcome**:
- Each sent message should produce a log line from the producer (with topic, partition, offset)
- Each message should also produce a log line from the consumer
- Messages with the same key should consistently go to the same partition
- Kafka UI should show all messages and consumer group lag

---

### Assignment 5: Consumer Groups Experiment `INTERMEDIATE`

**Objective**: See consumer group rebalancing in action.

**Tasks**:
1. Create a topic `group-test` with 3 partitions
2. Open 3 terminal windows and start 3 console consumers, ALL with the SAME group:
   ```bash
   docker exec kafka kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic group-test \
     --group test-group \
     --property print.partition=true
   ```
3. Open a 4th terminal and produce 12 messages (no keys, so round-robin distribution)
4. Observe: each consumer should receive messages from specific partitions
5. Now **stop one consumer** (Ctrl+C) and send 12 more messages
6. Observe: the remaining 2 consumers pick up the slack (rebalancing)
7. Use `kafka-consumer-groups.sh --describe` to see partition assignments

**Expected Outcome**:
- With 3 consumers and 3 partitions: each consumer gets exactly 1 partition
- After stopping 1 consumer: remaining 2 consumers split 3 partitions (one gets 2, one gets 1)
- `--describe` shows current partition-to-consumer assignment and any lag

---

## Part 3: Challenge Problems

### Challenge 1: Design a Simple Event System `ADVANCED`

**Scenario**: You are building an e-commerce notification system. When an order is placed, you need to:
1. Send an email confirmation
2. Update inventory
3. Notify the shipping service
4. Update the analytics dashboard

**Tasks**:
1. Design the Kafka topic structure. Consider:
   - How many topics do you need? One big topic or multiple specific ones?
   - How many partitions per topic? What is the partition key?
   - What is the appropriate replication factor?
2. Define the consumer groups. How many groups? Which services share a group?
3. Draw a diagram (on paper or using a tool) showing the complete flow
4. Implement it: create the topics via CLI, modify the Spring Boot app to produce "order placed" events, and add multiple consumers (one per service)
5. Test with 20 sample orders and verify each service (consumer) gets every event

> **Hint**: Think about whether email service and inventory service should be in the SAME consumer group or DIFFERENT groups. What happens if they are in the same group?

> **Hint**: The partition key should be something that ensures all events for the same order go to the same partition. `orderId` is a good candidate.

---

### Challenge 2: CLI Deep Exploration `ADVANCED`

**Objective**: Become a Kafka CLI power user.

**Tasks**:
1. Create a topic with 5 partitions
2. Produce 100 messages with keys (use a script or manual entry)
3. Use `kafka-consumer-groups.sh` to:
   - Check the current lag for your consumer group
   - Reset offsets to the earliest position
   - Reset offsets to a specific offset number
   - Reset offsets by shifting backwards by 10
4. Use `kafka-configs.sh` to:
   - View the current retention period for your topic
   - Change the retention period to 1 hour (3600000 ms)
   - Verify the change took effect
5. Use `kafka-log-dirs.sh` to check the disk usage of your topic

> **Hint**: To reset offsets, the consumer group must be INACTIVE (no running consumers).

> **Hint**: To alter topic config:
> ```bash
> docker exec kafka kafka-configs.sh \
>   --bootstrap-server localhost:9092 \
>   --alter --entity-type topics --entity-name <topic> \
>   --add-config retention.ms=3600000
> ```

---

### Challenge 3: Investigate Kafka's Log Storage `ADVANCED`

**Objective**: Understand how Kafka stores data on disk.

**Tasks**:
1. Create a topic `storage-test` with 2 partitions
2. Produce 50 messages to it
3. Enter the Kafka container and explore the log directory:
   ```bash
   docker exec -it kafka bash
   # Navigate to the data directory
   ls /var/lib/kafka/data/
   ```
4. Find the directory for `storage-test`. What subdirectories exist?
5. For each partition directory, examine:
   - `.log` files (actual message data)
   - `.index` files (offset index)
   - `.timeindex` files (timestamp index)
6. Answer these questions:
   - How does Kafka organize data on disk?
   - What is a log segment?
   - Why does Kafka use index files?
   - What determines when a new log segment is created?

> **Hint**: Each partition is a directory. Inside, data is split into **segments**. The active segment is the one being written to. Older segments are immutable.

> **Hint**: The `.index` file maps offsets to physical positions in the `.log` file, enabling fast lookups without scanning the entire log.

**Expected Outcome**:
- You should find directories named `storage-test-0` and `storage-test-1`
- Inside each, you will see files like `00000000000000000000.log`, `00000000000000000000.index`, `00000000000000000000.timeindex`
- The `.log` file contains the actual message bytes
- The filename is the base offset of that segment

---

## Grading Rubric

| Category | Weight | Criteria |
|---|---|---|
| Conceptual Questions | 30% | Accuracy, depth of explanation, use of examples |
| Hands-On Assignments | 40% | Successful completion, correct observations, screenshots of output |
| Challenge Problems | 30% | Design quality, working implementation, investigation depth |

---

**Tip**: Keep a learning journal. Write down what surprised you, what confused you, and any "aha!" moments. Kafka has a learning curve, but once the concepts click, everything builds on this foundation.
