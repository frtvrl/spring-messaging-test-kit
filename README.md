# Spring Messaging Test Kit

[![Java 25](https://github.com/frtvrl/spring-messaging-test-kit/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/frtvrl/spring-messaging-test-kit/actions/workflows/verify.yml)

A small Java 25 test fixture for observing Spring Kafka events. Open a probe before the action under test, then wait for one key or predicate. Each probe has its own offsets, so two tests can observe the same record without competing for a consumer group.

## Run the examples

```bash
./mvnw -B clean verify
```

JDK 25 is sufficient. The [JUnit suite](src/test/java/com/vural/messaging/KafkaProbeTest.java) starts one embedded KRaft broker with two partitions. No Docker or external Kafka cluster is required.

## Use in a test

Run `./mvnw install` in this repository, then add `com.vural:spring-messaging-test-kit:1.0.0-SNAPSHOT` with test scope to a compatible Spring Kafka project. The example assumes an existing topic, a String KafkaTemplate and an embedded broker.

```java
try (var probe = KafkaProbe.open(broker.getBrokersAsString(), "orders")) {
    template.send("orders", "order-42", "created").get(5, TimeUnit.SECONDS);
    var received = probe.awaitKey("order-42", Duration.ofSeconds(8));
    assertEquals("created", received.value());
}
```

For a payload assertion use `probe.await(r -> "created".equals(r.value()), timeout)`. A timeout throws `TimeoutException` with the topic and unmatched count. It omits message bodies.

## Why open before sending?

1. [KafkaProbe](src/main/java/com/vural/messaging/KafkaProbe.java) discovers partitions and resolves their end offsets immediately. Deferring this until the first poll could skip a message sent after construction.
2. Manual assignment avoids group rebalances. The consumer uses read-committed isolation and never commits offsets.
3. Polls share a monotonic time budget. A successful match removes just that record. Out-of-order assertions, duplicates and tombstones remain observable.

Use one thread per probe, a dedicated test topic, stable partitions and unique correlation keys. Each partition has its own snapshot point. Records in an open transaction can become visible later. The default buffer holds 1,000 records. Overflow closes the probe and fails the test instead of discarding events. The poll budget excludes setup and cannot interrupt a blocking predicate. A timeout only describes the observation window.
