package com.example.kafka.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * Settings for {@link com.example.kafka.service.PollingConsumerService}, a consumer that
 * polls on the caller's thread instead of a listener container.
 *
 * @param topic             topic to subscribe to
 * @param groupId           consumer group used when the caller does not pass one
 * @param pollTimeout       how long a single poll waits for records once partitions are assigned
 * @param assignmentTimeout how long to wait for the group join / partition assignment
 * @param maxPollRecords    upper bound of records handled (and acked) per call
 */
@ConfigurationProperties("app.polling-consumer")
public record PollingConsumerProperties(
        String topic,
        String groupId,
        @DefaultValue("1s") Duration pollTimeout,
        @DefaultValue("10s") Duration assignmentTimeout,
        @DefaultValue("10") int maxPollRecords) {
}
