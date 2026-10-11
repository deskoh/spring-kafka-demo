package com.example.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class TestKafkaListener<K, V> {

    private final CountDownLatch latch = new CountDownLatch(1);

    volatile K receivedKey;
    volatile V receivedPayload;

    @KafkaListener(
            topics = "${test.listener.topic}",
            groupId = "${test.listener.group}",
            containerFactory = "${test.listener.containerFactory:kafkaListenerContainerFactory}"
    )
    void listen(ConsumerRecord<K, V> record, Acknowledgment ack) {
        this.receivedKey = record.key();
        this.receivedPayload = record.value();
        this.latch.countDown();
        ack.acknowledge();
    }

    boolean awaitMessage() throws InterruptedException {
        return awaitMessage(Duration.ofSeconds(5));
    }

    boolean awaitMessage(Duration timeout) throws InterruptedException {
        return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    K receivedKey() {
        return receivedKey;
    }

    V receivedPayload() {
        return receivedPayload;
    }
}