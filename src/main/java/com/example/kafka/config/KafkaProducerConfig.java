package com.example.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class KafkaProducerConfig {

    private static final Logger log =  LoggerFactory.getLogger(KafkaProducerConfig.class);

    @Bean
    public NewTopic topic1() {
        return new NewTopic("prod.app.message.greeting.v1", 2, (short) 1);
    }

    /**
     * Beans for Kafka Producer
     */
    @Primary
    @Bean
    public ProducerFactory<String, Object> producerFactory(KafkaProperties kafkaProperties) {
        // Use existing Kafka properties
        Map<String, Object> props = kafkaProperties.buildProducerProperties();
        return new DefaultKafkaProducerFactory<>(props);
        /* DelegatingByTypeSerializer example (must be configured programatically)
        return new DefaultKafkaProducerFactory<>(props,
                new StringSerializer(),
                new DelegatingByTypeSerializer(Map.of(
                        byte[].class, new ByteArraySerializer(),
                        Object.class, new JacksonJsonSerializer()
                ), true));
         */
    }

    /**
     * Primary KafkaTemplate to distinguish it from DLT KafkaTemplate
     */
    @Primary
    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Beans for Dead Letter Topic publishing
     */
    @Bean
    ProducerFactory<String, byte[]> dltProducerFactory(
            KafkaProperties kafkaProperties, @Value("${spring.application.name}") String appName) {

        var props = kafkaProperties.buildProducerProperties();

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);

        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, appName + "-dlt");

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    KafkaTemplate<String, byte[]> dltKafkaTemplate(
            @Qualifier("dltProducerFactory") ProducerFactory dltProducerFactory) {
        return new KafkaTemplate<>(dltProducerFactory);
    }
}