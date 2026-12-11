package com.example.kafka.service;

import com.example.kafka.KafkaTestFixture;
import com.example.kafka.config.KafkaConsumerConfig;
import com.example.kafka.model.ReceivedMessage;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PollingConsumerServiceTest {

    private static final EmbeddedKafkaBroker broker = new EmbeddedKafkaKraftBroker(1, 1);

    private static KafkaProducer<byte[], byte[]> producer;

    private String topic;

    private String groupId;

    static class MockKafkaTemplateConfig {
        @Bean
        KafkaTemplate<String, byte[]> dltKafkaTemplate() {
            return Mockito.mock(KafkaTemplate.class);
        }
    }

    @BeforeAll
    static void setup() {
        broker.afterPropertiesSet();
        producer = KafkaTestFixture.setupProducer(broker);
    }

    @AfterAll
    static void tearDown() {
        producer.close();
        broker.destroy();
    }

    @BeforeEach
    void setupTest() {
        var id = UUID.randomUUID().toString().substring(0, 8);
        topic = "polling." + id;
        groupId = "group-" + id;
        broker.addTopics(new NewTopic(topic, 1, (short) 1));
    }

    private ApplicationContextRunner runner() {
        return KafkaTestFixture.runner()
                .withPropertyValues(
                        "spring.kafka.bootstrap-servers=" + broker.getBrokersAsString(),
                        "app.polling-consumer.topic=" + topic,
                        "app.polling-consumer.group-id=" + groupId,
                        "app.polling-consumer.poll-timeout=500ms")
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class))
                .withUserConfiguration(MockKafkaTemplateConfig.class, KafkaConsumerConfig.class,
                        PollingConsumerService.class);
    }

    private void send(String key, String value, RecordHeader... headers) throws Exception {
        var record = new ProducerRecord<>(topic, null, KafkaTestFixture.bytes(key),
                KafkaTestFixture.bytes(value), List.of(headers));
        producer.send(record).get();
    }

    private Long committedOffset(String group) {
        var props = KafkaTestUtils.consumerProps(broker, group, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.ByteArrayDeserializer.class);
        var tp = new TopicPartition(topic, 0);
        try (var consumer = new DefaultKafkaConsumerFactory<byte[], byte[]>(props).createConsumer()) {
            OffsetAndMetadata committed = consumer.committed(Set.of(tp)).get(tp);
            return committed == null ? null : committed.offset();
        }
    }

    @Test
    void whenRecordHasHeaders_handlerReceivesHeadersKeyAndValue() throws Exception {
        var binary = new byte[] { 0, 1, 2, (byte) 0xFF };
        send("k1", "hello",
                new RecordHeader("traceId", KafkaTestFixture.bytes("abc-123")),
                new RecordHeader("binary", binary));

        runner().run(context -> {
            var service = context.getBean(PollingConsumerService.class);
            var received = new ArrayList<ReceivedMessage>();
            var callerThread = Thread.currentThread();
            var handlerThreads = new ArrayList<Thread>();

            var processed = service.pollAndProcess(m -> {
                received.add(m);
                handlerThreads.add(Thread.currentThread());
            });

            assertThat(processed).isEqualTo(1);
            assertThat(handlerThreads).containsOnly(callerThread);
            var message = received.getFirst();
            assertThat(message.key()).isEqualTo("k1");
            assertThat(message.valueAsString()).isEqualTo("hello");
            assertThat(message.header("traceId")).contains("abc-123");
            assertThat(message.headers().get("binary")).isEqualTo(binary);
        });
    }

    @Test
    void whenProcessed_offsetIsCommittedAndNotRedelivered() throws Exception {
        send("k1", "one");
        send("k2", "two");

        runner().run(context -> {
            var service = context.getBean(PollingConsumerService.class);

            assertThat(service.pollAndProcess(m -> { })).isEqualTo(2);
            assertThat(committedOffset(groupId)).isEqualTo(2L);
            assertThat(service.pollAndProcess(m -> { })).isZero();
        });
    }

    @Test
    void whenHandlerFails_failedAndRemainingRecordsAreRedelivered() throws Exception {
        send("k1", "one");
        send("k2", "two");
        send("k3", "three");

        runner().run(context -> {
            var service = context.getBean(PollingConsumerService.class);

            assertThatThrownBy(() -> service.pollAndProcess(m -> {
                if (m.offset() == 1) {
                    throw new IllegalStateException("boom");
                }
            }))
                    .isInstanceOf(PollingConsumerService.ProcessingException.class)
                    .hasRootCauseMessage("boom");
            assertThat(committedOffset(groupId)).isEqualTo(1L);

            var redelivered = new ArrayList<String>();
            assertThat(service.pollAndProcess(m -> redelivered.add(m.valueAsString()))).isEqualTo(2);
            assertThat(redelivered).containsExactly("two", "three");
            assertThat(committedOffset(groupId)).isEqualTo(3L);
        });
    }

    @Test
    void eachConsumerGroupReceivesAllRecords() throws Exception {
        send("k1", "one");

        runner().run(context -> {
            var service = context.getBean(PollingConsumerService.class);
            var otherGroup = groupId + "-other";

            assertThat(service.pollAndProcess(m -> { })).isEqualTo(1);
            assertThat(service.pollAndProcess(otherGroup, m -> { })).isEqualTo(1);
            assertThat(committedOffset(groupId)).isEqualTo(1L);
            assertThat(committedOffset(otherGroup)).isEqualTo(1L);
        });
    }

    @Test
    void whenGroupIdIsBlank_failsFast() {
        runner().run(context -> {
            var service = context.getBean(PollingConsumerService.class);

            assertThatThrownBy(() -> service.pollAndProcess(" ", m -> { }))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("groupId");
        });
    }
}
