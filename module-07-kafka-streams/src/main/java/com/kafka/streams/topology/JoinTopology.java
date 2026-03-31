package com.kafka.streams.topology;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Join topology that enriches an orders stream with customer information.
 *
 * This demonstrates a KStream-KTable left join:
 * - KStream: orders (key = customerId, value = order details)
 * - KTable: customers (key = customerId, value = customer name)
 * - Result: enriched orders with customer name appended
 *
 * Key concepts:
 *
 * 1. CO-PARTITIONING REQUIREMENT:
 *    Both "orders" and "customers" topics MUST have the same number of partitions
 *    and use the same partitioning strategy (default partitioner on the same key).
 *    If not, the join will produce incorrect results silently.
 *
 * 2. LEFT JOIN behavior:
 *    - If a matching customer exists: order is enriched with customer name
 *    - If no matching customer exists: order passes through with "UNKNOWN" as the name
 *    - An inner join would drop orders without matching customers
 *
 * 3. KTable updates:
 *    When a customer record is updated in the "customers" topic, subsequent
 *    orders for that customer will use the new name. Existing (already joined)
 *    records are NOT re-processed.
 */
@Component
public class JoinTopology {

    private static final Logger log = LoggerFactory.getLogger(JoinTopology.class);

    private static final String ORDERS_TOPIC = "orders";
    private static final String CUSTOMERS_TOPIC = "customers";
    private static final String OUTPUT_TOPIC = "enriched-orders";

    @Autowired
    public void buildTopology(StreamsBuilder builder) {
        log.info("Building Join topology");

        // Read orders as a KStream (each order is an independent event)
        KStream<String, String> ordersStream = builder.stream(
                ORDERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Read customers as a KTable (we only care about the latest name per customerId)
        // The KTable automatically keeps the latest value per key
        KTable<String, String> customersTable = builder.table(
                CUSTOMERS_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()),
                Materialized.as("customers-store")
        );

        // Left join: enrich each order with the customer name
        // - Left join ensures orders without matching customers still pass through
        // - The ValueJoiner combines the order value with the customer value
        KStream<String, String> enrichedOrders = ordersStream.leftJoin(
                customersTable,
                (orderValue, customerName) -> {
                    // customerName is null if no matching customer exists (left join)
                    String name = (customerName != null) ? customerName : "UNKNOWN";
                    return orderValue + " by " + name;
                },
                // Specify Serdes for the join (key serde and both value serdes)
                Joined.with(Serdes.String(), Serdes.String(), Serdes.String())
        );

        // Write enriched orders to output topic
        enrichedOrders
                .peek((key, value) -> log.debug("Enriched order: key={}, value={}", key, value))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));
    }
}
