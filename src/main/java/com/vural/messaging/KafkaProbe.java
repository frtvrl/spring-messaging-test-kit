package com.vural.messaging;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

/**
 * Single-threaded test fixture. Open before triggering the system under test.
 * The probe owns its consumer and never commits offsets.
 */
public final class KafkaProbe implements AutoCloseable {
    private final Consumer<String, String> consumer;
    private final String topic;
    private final ArrayDeque<ConsumerRecord<String, String>> buffered = new ArrayDeque<>();
    private final int capacity;

    public static KafkaProbe open(String brokers, String topic) {
        return open(brokers, topic, 1_000);
    }

    public static KafkaProbe open(String brokers, String topic, int capacity) {
        if (capacity <= 0 || topic.isBlank()) {
            throw new IllegalArgumentException("Provide a topic and a positive capacity");
        }
        var factory = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none",
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
        return new KafkaProbe(factory.createConsumer(), topic, capacity);
    }

    private KafkaProbe(Consumer<String, String> consumer, String topic, int capacity) {
        this.consumer = consumer;
        this.topic = topic;
        this.capacity = capacity;
        try {
            var timeout = Duration.ofSeconds(10);
            var partitions = consumer.partitionsFor(topic, timeout).stream()
                    .map(p -> new TopicPartition(topic, p.partition())).toList();
            if (partitions.isEmpty()) {
                throw new IllegalArgumentException("No partitions for " + topic);
            }
            consumer.assign(partitions);
            // Resolve offsets now. A lazy seekToEnd may skip the event sent after open().
            consumer.endOffsets(partitions, timeout).forEach((partition, offset) -> consumer.seek(partition, offset));
        } catch (RuntimeException failure) {
            consumer.close(Duration.ZERO);
            throw failure;
        }
    }

    public ConsumerRecord<String, String> awaitKey(String key, Duration timeout) throws TimeoutException {
        return await(record -> Objects.equals(key, record.key()), timeout);
    }

    public ConsumerRecord<String, String> await(Predicate<ConsumerRecord<String, String>> matches,
                                                 Duration timeout) throws TimeoutException {
        Objects.requireNonNull(matches);
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("Timeout must be positive");
        }
        long budget = timeout.toNanos();
        long start = System.nanoTime();
        while (true) {
            var iterator = buffered.iterator();
            while (iterator.hasNext()) {
                var record = iterator.next();
                if (matches.test(record)) {
                    iterator.remove();
                    return record;
                }
            }
            long remaining = budget - (System.nanoTime() - start);
            if (remaining <= 0) {
                throw new TimeoutException("No matching record on " + topic + " within " + timeout
                        + " (" + buffered.size() + " unmatched)");
            }
            var batch = consumer.poll(Duration.ofNanos(remaining));
            if (batch.count() > capacity - buffered.size()) {
                close();
                throw new IllegalStateException("Probe capacity exceeded on " + topic + ". Use an isolated topic.");
            }
            batch.forEach(buffered::addLast);
        }
    }

    @Override
    public void close() {
        buffered.clear();
        consumer.close(Duration.ofSeconds(2));
    }
}
