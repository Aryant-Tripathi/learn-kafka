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

import java.util.Arrays;

/**
 * Classic Word Count topology -- the "Hello World" of stream processing.
 *
 * Processing pipeline:
 * 1. Read sentences from "word-count-input" topic (KStream)
 * 2. Split each sentence into individual words (flatMapValues)
 * 3. Group by the word itself as the new key (groupBy -- triggers repartition)
 * 4. Count occurrences per word (count -- stateful, creates state store)
 * 5. Write word counts to "word-count-output" topic
 *
 * The count operation creates a state store named "word-counts-store" that can
 * be queried via interactive queries (see StreamsController).
 *
 * Note: groupBy() changes the key, which triggers a repartition. The intermediate
 * repartition topic is automatically created by Kafka Streams.
 */
@Component
public class WordCountTopology {

    private static final Logger log = LoggerFactory.getLogger(WordCountTopology.class);

    private static final String INPUT_TOPIC = "word-count-input";
    private static final String OUTPUT_TOPIC = "word-count-output";
    public static final String STORE_NAME = "word-counts-store";

    /**
     * The @Autowired StreamsBuilder is provided by the StreamsBuilderFactoryBean.
     * Spring calls this method during context initialization to build the topology.
     *
     * This topology demonstrates:
     * - flatMapValues: one input record -> multiple output records (stateless)
     * - groupBy: re-key by word (triggers repartition)
     * - count: stateful aggregation backed by a state store
     * - toStream().to(): convert KTable back to KStream and write to output topic
     */
    @Autowired
    public void buildTopology(StreamsBuilder builder) {
        log.info("Building Word Count topology");

        // Step 1: Read from input topic as a stream of sentences
        KStream<String, String> textLines = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Step 2-4: Split into words, group by word, count
        KTable<String, Long> wordCounts = textLines
                // Convert to lowercase for case-insensitive counting
                .mapValues(value -> value.toLowerCase())
                // Split each sentence into words
                // flatMapValues produces zero or more output records per input record
                .flatMapValues(value -> Arrays.asList(value.split("\\W+")))
                // Filter out empty strings that may result from splitting
                .filter((key, word) -> word != null && !word.isEmpty())
                // Group by the word itself as the key
                // This triggers a repartition because we are changing the key
                .groupBy(
                        (key, word) -> word,
                        Grouped.with(Serdes.String(), Serdes.String())
                )
                // Count occurrences, materialized to a named state store
                // The state store enables interactive queries
                .count(
                        Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(STORE_NAME)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.Long())
                );

        // Step 5: Write the results to the output topic
        // KTable.toStream() converts the changelog to an event stream
        wordCounts.toStream()
                .peek((key, value) -> log.debug("Word: {}, Count: {}", key, value))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.Long()));
    }
}
