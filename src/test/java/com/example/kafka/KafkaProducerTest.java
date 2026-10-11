package com.example.kafka;

import com.example.kafka.config.KafkaProducerConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

public class KafkaProducerTest {
    private static final String id = UUID.randomUUID().toString().substring(0, 8);

    private static final String topic = "orders." + id;

    private static final String deadLetterTopic = topic + ".DLT";

    private static final String groupId = "group-" + id;

    private static Consumer<byte[], byte[]> testConsumer;

    private static final EmbeddedKafkaBroker broker = new EmbeddedKafkaKraftBroker(
            1, 1, topic, deadLetterTopic);

    @BeforeAll
    static void setup() {
        broker.afterPropertiesSet();
        // broker.addTopics(topic, deadLetterTopic);

        testConsumer = KafkaTestFixture.setupConsumer(broker, groupId);
        testConsumer.subscribe(List.of(topic, deadLetterTopic));
    }

    @AfterAll
    static void tearDown() {
        testConsumer.close();
        broker.destroy();
    }

    private ApplicationContextRunner runner() {
        return KafkaTestFixture.runner()
                .withUserConfiguration(KafkaProducerConfig.class);
    }

    @Test
    public void whenKafkaTemplateSendMessage_messageCanBeReceived() throws Exception {
        runner().run(context -> {
            // act
            var kafkaTemplate = context.getBean(KafkaTemplate.class);
            String data = "Sending with our own simple KafkaProducer";
            kafkaTemplate.send(topic, data);

            // assert (serialized string will be quoted, use `contains` to test)
            var record = KafkaTestUtils.getSingleRecord(testConsumer, topic);
            assertThat(KafkaTestFixture.text(record.value())).contains(data);
        });
    }

    @Test
    public void whenDltKafkaTemplateSendMessage_messageCanBeReceived() throws Exception {
        runner().run(context -> {
            // act
            var kafkaTemplate = (KafkaTemplate<byte[], byte[]>)context.getBean("dltKafkaTemplate");
            var data = KafkaTestFixture.randomBytes(128);
            kafkaTemplate.send(deadLetterTopic, data);

            // assert
            var record = KafkaTestUtils.getSingleRecord(testConsumer, deadLetterTopic, Duration.ofSeconds(2));
            assertArrayEquals(data, record.value());
        });
    }


}
