package com.kafka.streams.topology;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Stateful aggregation topology that computes running order totals per customer.
 *
 * Processing pipeline:
 * 1. Read orders from "orders" topic (key = customerId, value = order details string)
 * 2. Extract the order amount from the value string (mapValues)
 * 3. Group by key (customerId) -- no repartition since key is unchanged
 * 4. Aggregate: sum up order amounts per customer
 * 5. Write running totals to "customer-totals" topic
 *
 * Input format: key=customerId, value="order-{id}-amount-{amount}"
 * Example: key="cust-1", value="order-100-amount-50.0"
 *
 * The aggregate operation differs from count and reduce:
 * - count: simply counts records per key
 * - reduce: combines values but cannot change the type
 * - aggregate: most flexible -- custom initializer, adder, and can change the value type
 */
@Component
public class AggregationTopology {

    private static final Logger log = LoggerFactory.getLogger(AggregationTopology.class);

    private static final String INPUT_TOPIC = "orders";
    private static final String OUTPUT_TOPIC = "customer-totals";
    public static final String STORE_NAME = "customer-totals-store";

    @Autowired
    public void buildTopology(StreamsBuilder builder) {
        log.info("Building Aggregation topology");

        // Read orders stream (key = customerId)
        KStream<String, String> orders = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Extract amount from order string and aggregate per customer
        KTable<String, Double> customerTotals = orders
                // Parse the amount from the order string
                // Expected format: "order-{id}-amount-{amount}"
                .mapValues(value -> {
                    try {
                        String amountStr = value.substring(value.lastIndexOf("-") + 1);
                        return Double.parseDouble(amountStr);
                    } catch (Exception e) {
                        log.warn("Failed to parse amount from: {}", value);
                        return 0.0;
                    }
                })
                // Group by key (customerId) -- no repartition needed since key is unchanged
                // groupByKey is preferred over groupBy when you want to keep the existing key
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                // Aggregate: compute running sum of order amounts per customer
                // - Initializer: starting value of 0.0 for each new key
                // - Adder: add the new order amount to the running total
                // - Materialized: name the state store and specify Serdes
                .aggregate(
                        () -> 0.0,  // Initializer -- called once per new key
                        (customerId, orderAmount, runningTotal) -> runningTotal + orderAmount,  // Adder
                        Materialized.<String, Double, KeyValueStore<Bytes, byte[]>>as(STORE_NAME)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Double())
                );

        // Write aggregated totals to output topic
        customerTotals.toStream()
                .peek((key, value) -> log.debug("Customer: {}, Total: {}", key, value))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Double()));
    }
}
