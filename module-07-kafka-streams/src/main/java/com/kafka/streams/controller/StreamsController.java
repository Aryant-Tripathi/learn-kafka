package com.kafka.streams.controller;

import com.kafka.streams.topology.AggregationTopology;
import com.kafka.streams.topology.WordCountTopology;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * REST controller for interactive queries on Kafka Streams state stores.
 *
 * Interactive queries allow you to read from state stores directly via HTTP,
 * without needing to consume from an output topic. This is useful for:
 * - Building real-time dashboards
 * - Serving point lookups (e.g., "what is the current count for word X?")
 * - Avoiding the need for an external database
 *
 * IMPORTANT: In a distributed deployment where multiple instances run the
 * Kafka Streams application, each instance only has the state for its assigned
 * partitions. You would need to:
 * 1. Configure application.server on each instance
 * 2. Use KafkaStreams.queryMetadataForKey() to find the owning instance
 * 3. Proxy the request to the correct instance if the key is not local
 *
 * This example assumes a single instance for simplicity.
 */
@RestController
@RequestMapping("/api/streams")
public class StreamsController {

    private static final Logger log = LoggerFactory.getLogger(StreamsController.class);

    private final StreamsBuilderFactoryBean factoryBean;

    public StreamsController(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    /**
     * Get the count for a specific word from the word-counts state store.
     *
     * @param word the word to look up
     * @return the count, or 0 if the word has not been seen
     */
    @GetMapping("/wordcount/{word}")
    public ResponseEntity<Map<String, Object>> getWordCount(@PathVariable String word) {
        try {
            ReadOnlyKeyValueStore<String, Long> store = getStore(
                    WordCountTopology.STORE_NAME
            );

            Long count = store.get(word);
            Map<String, Object> result = new HashMap<>();
            result.put("word", word);
            result.put("count", count != null ? count : 0L);

            return ResponseEntity.ok(result);
        } catch (Exception e) {
            log.error("Error querying word count store", e);
            return handleStoreError(e);
        }
    }

    /**
     * Get all word counts from the state store.
     *
     * WARNING: This iterates over the entire state store. For large stores,
     * this can be slow and memory-intensive. In production, consider pagination
     * or range queries instead.
     *
     * @return a map of all words and their counts
     */
    @GetMapping("/wordcount")
    public ResponseEntity<Map<String, Long>> getAllWordCounts() {
        try {
            ReadOnlyKeyValueStore<String, Long> store = getStore(
                    WordCountTopology.STORE_NAME
            );

            Map<String, Long> counts = new HashMap<>();
            try (KeyValueIterator<String, Long> iterator = store.all()) {
                while (iterator.hasNext()) {
                    KeyValue<String, Long> kv = iterator.next();
                    counts.put(kv.key, kv.value);
                }
            }

            return ResponseEntity.ok(counts);
        } catch (Exception e) {
            log.error("Error querying word count store", e);
            return handleStoreError(e);
        }
    }

    /**
     * Get the running total for a specific customer from the customer-totals state store.
     *
     * @param customerId the customer ID to look up
     * @return the running total, or 0.0 if no orders exist
     */
    @GetMapping("/customer-total/{customerId}")
    public ResponseEntity<Map<String, Object>> getCustomerTotal(@PathVariable String customerId) {
        try {
            ReadOnlyKeyValueStore<String, Double> store = getStore(
                    AggregationTopology.STORE_NAME
            );

            Double total = store.get(customerId);
            Map<String, Object> result = new HashMap<>();
            result.put("customerId", customerId);
            result.put("total", total != null ? total : 0.0);

            return ResponseEntity.ok(result);
        } catch (Exception e) {
            log.error("Error querying customer totals store", e);
            return handleStoreError(e);
        }
    }

    /**
     * Helper method to get a read-only state store handle.
     *
     * The store may not be available if:
     * - Kafka Streams is still starting up (REBALANCING state)
     * - The store is being restored from its changelog topic
     * - The store name is incorrect
     *
     * @param storeName the name of the state store
     * @return a read-only handle to the state store
     */
    @SuppressWarnings("unchecked")
    private <K, V> ReadOnlyKeyValueStore<K, V> getStore(String storeName) {
        KafkaStreams kafkaStreams = factoryBean.getKafkaStreams();
        if (kafkaStreams == null) {
            throw new IllegalStateException("KafkaStreams instance is not available");
        }

        return kafkaStreams.store(
                StoreQueryParameters.fromNameAndType(
                        storeName,
                        QueryableStoreTypes.keyValueStore()
                )
        );
    }

    /**
     * Handle state store errors gracefully.
     * InvalidStateStoreException typically means the store is not yet ready.
     */
    private <T> ResponseEntity<T> handleStoreError(Exception e) {
        if (e instanceof org.apache.kafka.streams.errors.InvalidStateStoreException) {
            // Store is not ready -- Kafka Streams is still starting or rebalancing
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
        }
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
    }
}
