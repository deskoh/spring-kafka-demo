package com.example.kafka.config;

import com.example.kafka.KafkaTestFixture;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;

public class KafkaConfigTest {

    static class MockKafkaTemplateConfig {
        @Bean
        KafkaTemplate<String, byte[]> dltKafkaTemplate() {
            return Mockito.mock(KafkaTemplate.class);
        }
    }

    private ApplicationContextRunner runner() {
        return KafkaTestFixture.runner()
                // Required for Message Converter
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class))
                // .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class))
                .withUserConfiguration(MockKafkaTemplateConfig.class, KafkaConsumerConfig.class);
    }

    @Test
    void ConsumerConfigurationSetupCorrectly() {
        runner().run(context -> {
            // Assert Kafka consumer-related bean count
            assertThat(context).getBeans(ConsumerFactory.class).hasSize(2);
            assertThat(context).getBeans(KafkaListenerContainerFactory.class).hasSize(2);

            // Assert KafkaListenerContainerFactory wired to correct ConsumerFactory
            var consumerFactoryMap = context.getBeansOfType(ConsumerFactory.class);
            var listenerContainerFactoryMap = context.getBeansOfType(ConcurrentKafkaListenerContainerFactory.class);

            assertThat(listenerContainerFactoryMap.get("kafkaListenerContainerFactory").getConsumerFactory())
                    .isSameAs(consumerFactoryMap.get("consumerFactory"));
            assertThat(listenerContainerFactoryMap.get("notificationListenerContainerFactory").getConsumerFactory())
                    .isSameAs(consumerFactoryMap.get("notificationConsumerFactory"));
        });
    }

}
