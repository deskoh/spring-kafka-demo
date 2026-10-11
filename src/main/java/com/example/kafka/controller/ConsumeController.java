package com.example.kafka.controller;

import com.example.kafka.model.Greeting;
import com.example.kafka.service.ConsumerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/consume")
public class ConsumeController {

    private final ConsumerService consumerService;

    public ConsumeController(ConsumerService consumerService) {
        this.consumerService = consumerService;
    }

    // PUT /api/consume/start
    @PutMapping("/start")
    @ResponseStatus(HttpStatus.OK)
    public String start() {
        return "start";
    }

    // PUT /api/consume/stop
    @PutMapping("/stop")
    @ResponseStatus(HttpStatus.OK)
    public String stop() {
        return "stop";
    }


    @KafkaListener(groupId = "hello", topicPartitions = @TopicPartition(
            topic = "${topic.broadcast.name}")
    )
    public void onOrderCreated(@Payload Greeting event, @Header(KafkaHeaders.OFFSET) long offset, Acknowledgment ack) {
        log.info("Received on thread {} / offset {}: {}", Thread.currentThread().threadId(), offset, event);
        consumerService.processOrder(event);
        ack.acknowledge();
    }

    @KafkaListener(groupId = "", topicPartitions = @TopicPartition(
            topic = "${topic.broadcast.name}",
            partitions = "#{@finder.partitions('${topic.broadcast.name}')}"),
            containerFactory = "notificationListenerContainerFactory"
    )
    public void onOrderCreatedNotification(@Payload Greeting event, @Header(KafkaHeaders.OFFSET) long offset) {
        consumerService.processOrderNotification(event);
        log.info("Notification received on thread {} / offset {}: {}", Thread.currentThread().threadId(), offset, event);
    }
}
