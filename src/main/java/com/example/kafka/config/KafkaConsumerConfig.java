package com.example.kafka.config;

import com.example.kafka.controller.ConsumerRetryPolicy;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.converter.ByteArrayJacksonJsonMessageConverter;
import org.springframework.kafka.support.converter.RecordMessageConverter;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(PollingConsumerProperties.class)
public class KafkaConsumerConfig {

    private static final Logger log =  LoggerFactory.getLogger(KafkaConsumerConfig.class);

    static final String DEAD_LETTER_SUFFIX = ".DLT";

    /**
     * Beans for Kafka Consumer Deserialization
     */
    @Bean
    public RecordMessageConverter messageConverter(JsonMapper jsonMapper) {
        return new ByteArrayJacksonJsonMessageConverter(jsonMapper);
    }

    /**
     * Beans for Kafka Consumer Error Handling
     */
    @Bean
    public DefaultErrorHandler errorHandler(
            @Qualifier("dltKafkaTemplate")KafkaTemplate<String,byte[]> template) {
        // partition -1 lets the producer pick, so the DLT need not match the source topic's partition count
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, exception) -> new TopicPartition(record.topic() + DEAD_LETTER_SUFFIX, -1));

        var handler = new DefaultErrorHandler(
                (record, exception) -> {
                    var rootCause = NestedExceptionUtils.getMostSpecificCause(exception);
                    log.error("Sending to DLT. topic={}, partition={}, offset={}, key={}, cause={}: {}",
                            record.topic(), record.partition(), record.offset(), record.key(),
                            rootCause.getClass().getSimpleName(), rootCause.getMessage(), exception);
                    recoverer.accept(record, exception);
                },
                ConsumerRetryPolicy.backOff()
        );
        // Add business logic exceptions if required
        ConsumerRetryPolicy.NOT_RETRYABLE.forEach(handler::addNotRetryableExceptions);
        handler.setCommitRecovered(true);
        // handler.setLogLevel(KafkaException.Level.ERROR);
        return handler;
    }


    /**
     * Beans for Kafka Consumer
     */
    @Bean
    public ConsumerFactory<String, byte[]> consumerFactory(KafkaProperties kafkaProperties) {
        // Use existing Kafka Properties
        var props = kafkaProperties.buildConsumerProperties();
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public KafkaListenerContainerFactory<?> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<String, byte[]> consumerFactory) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, byte[]>();
        // Autoconfigures container props, ConsumerFactory, CommonErrorHandler and RecordMessageConverter
        configurer.configure(
                (ConcurrentKafkaListenerContainerFactory)factory,
                (ConsumerFactory)consumerFactory);
        return factory;
    }

    @Bean
    public ConsumerFactory<String, String> notificationConsumerFactory(KafkaProperties kafkaProperties) {
        // start from the Spring Boot properties
        Map<String, Object> props = kafkaProperties.buildConsumerProperties();
        // override just for this factory
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public KafkaListenerContainerFactory<?> notificationListenerContainerFactory(
            ConsumerFactory<String, String> notificationConsumerFactory,
            RecordMessageConverter messageConverter) {

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();

        factory.setConsumerFactory(notificationConsumerFactory);
        // For standalone consumer, skip setting of factory ackMode (and use defaults)
        // Override default error handling of 9 retries with 0 retries without DLT
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        factory.setRecordMessageConverter(messageConverter);

        return factory;
    }

    /**
     * For runtime partition discovery and assignment
     */
    @Bean
    public PartitionFinder finder(
            @Qualifier("notificationConsumerFactory")ConsumerFactory<String, String> consumerFactory) {
        return new PartitionFinder(consumerFactory);
    }

    public static class PartitionFinder {
        private final ConsumerFactory<String, String> consumerFactory;

        public PartitionFinder(ConsumerFactory<String, String> consumerFactory) {
            this.consumerFactory = consumerFactory;
        }

        public String[] partitions(String topic) {
            try (var consumer = consumerFactory.createConsumer()) {
                return consumer.partitionsFor(topic).stream()
                        .map(pi -> "" + pi.partition())
                        .toArray(String[]::new);
            }
        }

    }
}