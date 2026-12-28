package com.vural.messaging;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class KafkaProbeTest {
    static final String TOPIC = "orders";
    static final Duration WAIT = Duration.ofSeconds(8);
    static final EmbeddedKafkaKraftBroker BROKER = new EmbeddedKafkaKraftBroker(1, 2, TOPIC);
    static DefaultKafkaProducerFactory<String, String> producers;
    static KafkaTemplate<String, String> template;

    @BeforeAll
    static void start() {
        BROKER.afterPropertiesSet();
        producers = new DefaultKafkaProducerFactory<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class));
        template = new KafkaTemplate<>(producers);
    }

    @AfterAll
    static void stop() {
        try {
            if (producers != null) producers.destroy();
        } finally {
            BROKER.destroy();
        }
    }

    private KafkaProbe open() {
        return KafkaProbe.open(BROKER.getBrokersAsString(), TOPIC);
    }

    private void send(int partition, String key, String value) throws Exception {
        template.send(TOPIC, partition, key, value).get(8, TimeUnit.SECONDS);
    }

    @Test
    void excludesHistoryOnBothPartitions() throws Exception {
        send(0, "id", "old-0");
        send(1, "id", "old-1");
        try (var probe = open()) {
            send(1, "id", "new");
            assertEquals("new", probe.awaitKey("id", WAIT).value());
            assertThrows(TimeoutException.class, () -> probe.awaitKey("id", Duration.ofMillis(300)));
        }
    }

    @Test
    void canReadKeysOutOfOrderWithoutLosingRecords() throws Exception {
        try (var probe = open()) {
            send(0, "first", "a");
            send(0, "second", "b");
            assertEquals("b", probe.awaitKey("second", WAIT).value());
            assertEquals("a", probe.awaitKey("first", WAIT).value());
        }
    }

    @Test
    void separateObserversSeeTheSameRecord() throws Exception {
        try (var a = open(); var b = open()) {
            send(1, "order", "created");
            var one = a.await(r -> "created".equals(r.value()), WAIT);
            var two = b.awaitKey("order", WAIT);
            assertEquals(1, one.partition());
            assertEquals(one.offset(), two.offset());
            assertEquals(one.partition(), two.partition());
        }
    }

    @Test
    void preservesDuplicateDeliveries() throws Exception {
        try (var probe = open()) {
            send(0, "same", "a");
            send(0, "same", "a");
            assertTrue(probe.awaitKey("same", WAIT).offset() < probe.awaitKey("same", WAIT).offset());
        }
    }

    @Test
    void timeoutRetainsUnmatchedEventsAndOmitsContents() throws Exception {
        try (var probe = open()) {
            send(1, "other", "private-payload");
            var failure = assertThrows(TimeoutException.class,
                    () -> probe.awaitKey("missing", Duration.ofMillis(400)));
            assertTrue(failure.getMessage().contains(TOPIC));
            assertFalse(failure.getMessage().contains("private-payload"));
            assertEquals("private-payload", probe.awaitKey("other", WAIT).value());
        }
    }

    @Test
    void failsLoudlyWhenCapacityIsExceeded() throws Exception {
        try (var probe = KafkaProbe.open(BROKER.getBrokersAsString(), TOPIC, 1)) {
            send(0, "a", "1");
            send(1, "b", "2");
            assertThrows(IllegalStateException.class, () -> probe.awaitKey("c", WAIT));
        }
    }

    @Test
    void supportsTombstonesAndNullKeys() throws Exception {
        try (var probe = open()) {
            send(0, null, "unkeyed");
            send(1, "deleted", null);
            assertNull(probe.awaitKey("deleted", WAIT).value());
            assertEquals("unkeyed", probe.awaitKey(null, WAIT).value());
        }
    }

    @Test
    void validatesTimeoutAndCapacity() {
        assertThrows(IllegalArgumentException.class, () -> KafkaProbe.open("unused", TOPIC, 0));
        try (var probe = open()) {
            assertThrows(IllegalArgumentException.class, () -> probe.awaitKey("id", Duration.ZERO));
        }
    }
}
