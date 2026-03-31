package com.kafka.streams.topology;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Windowed operations topology that counts events per key within tumbling time windows.
 *
 * Processing pipeline:
 * 1. Read events from "events" topic (key = eventType)
 * 2. Group by key (eventType)
 * 3. Apply tumbling window of 1 minute (non-overlapping, fixed-size)
 * 4. Count events per window
 * 5. Format the windowed key and write to "windowed-counts" topic
 *
 * Tumbling windows divide time into fixed, non-overlapping intervals.
 * For a 1-minute tumbling window:
 *   [00:00-01:00), [01:00-02:00), [02:00-03:00), ...
 * Each event falls into exactly one window based on its timestamp.
 *
 * The windowed count creates a WindowStore state store, which stores
 * values indexed by both key and window time range.
 */
@Component
public class WindowedTopology {

    private static final Logger log = LoggerFactory.getLogger(WindowedTopology.class);

    private static final String INPUT_TOPIC = "events";
    private static final String OUTPUT_TOPIC = "windowed-counts";
    public static final String STORE_NAME = "event-window-counts-store";

    @Autowired
    public void buildTopology(StreamsBuilder builder) {
        log.info("Building Windowed topology");

        // Read events stream
        KStream<String, String> events = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Group by key and apply tumbling window, then count
        KTable<Windowed<String>, Long> windowedCounts = events
                // Group by key (eventType) -- no repartition since key is unchanged
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                // Apply tumbling window of 1 minute
                // TimeWindows.ofSizeWithNoGrace: no grace period for late arrivals
                // Use ofSizeAndGrace for a grace period to handle late events
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                // Count events per key per window
                .count(
                        Materialized.<String, Long, WindowStore<Bytes, byte[]>>as(STORE_NAME)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                );

        // Convert windowed KTable to KStream and write to output
        // The Windowed<String> key contains both the original key and the window time range
        windowedCounts.toStream()
                // Format the windowed key as "key@[start-end]" for readability
                .map((windowedKey, count) -> {
                    String formattedKey = String.format("%s@[%d-%d]",
                            windowedKey.key(),
                            windowedKey.window().start(),
                            windowedKey.window().end()
                    );
                    return KeyValue.pair(formattedKey, count);
                })
                .peek((key, value) -> log.debug("Windowed count: {} = {}", key, value))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Long()));
    }
}
