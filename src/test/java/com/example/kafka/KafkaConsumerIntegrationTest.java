package com.example.kafka;

import com.example.kafka.config.KafkaConsumerConfig;
import com.example.kafka.controller.ConsumeController;
import com.example.kafka.service.ConsumerService;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = "${topic.broadcast.name}")
@DirtiesContext
public class KafkaConsumerIntegrationTest {
    private static final String id = UUID.randomUUID().toString().substring(0, 8);

    private static final String topic = "orders." + id;

    private static final String deadLetterTopic = topic + ".DLT";

    @Autowired
    private EmbeddedKafkaBroker broker;

//    private static final EmbeddedKafkaBroker broker = new EmbeddedKafkaKraftBroker(
//            1, 1, topic, deadLetterTopic);


    @MockitoBean
    ConsumerService consumerService;

    @MockitoBean
    KafkaConsumerConfig.PartitionFinder finder;

    @Autowired
    ConsumeController consumeController;

    private static KafkaProducer<byte[], byte[]> producer;

    @BeforeAll
    static void setup() {
        // broker.afterPropertiesSet();
        // producer = KafkaTestFixture.setupProducer(broker);
    }

    @BeforeEach
    void setupTest() {
        producer = KafkaTestFixture.setupProducer(broker);
        when(finder.partitions(anyString()))
                .thenReturn(new String[] { "0" });
    }

    @AfterAll
    static void teardown() {
        // broker.destroy();
    }

    @Test
    void whenJsonIsSent_kafkaListenerContainerFactoryCanDeser() throws ExecutionException, InterruptedException {
        // arramge
        var payload = KafkaTestFixture.bytes("{\"msg\": \"name\"}");

        // act
        producer.send(new ProducerRecord<>(topic, payload)).get();
    }
}
