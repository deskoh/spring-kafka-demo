package com.example.kafka.service;

import com.example.kafka.config.PollingConsumerProperties;
import com.example.kafka.model.ReceivedMessage;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.support.KafkaUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Polls a topic on the <b>caller's thread</b> (no listener container) and acks each record
 * (synchronous offset commit) only after the handler has processed it.
 * <p>
 * A {@code KafkaConsumer} is not thread-safe, and callers (e.g. web requests on virtual threads)
 * can arrive on any thread, so every call creates, uses and closes its own consumer. The cost is
 * a consumer-group join/rebalance per call.
 * <p>
 * Delivery is at-least-once: if the handler throws, the failed record and the rest of the batch
 * are not committed and will be delivered again on the next call.
 */
@Slf4j
@Service
public class PollingConsumerService {

    private static final Duration ASSIGNMENT_POLL_INTERVAL = Duration.ofMillis(100);

    private final ConsumerFactory<String, byte[]> consumerFactory;

    private final PollingConsumerProperties properties;

    public PollingConsumerService(ConsumerFactory<String, byte[]> consumerFactory,
                                  PollingConsumerProperties properties) {
        this.consumerFactory = consumerFactory;
        this.properties = properties;
    }

    /** Poll once using the configured consumer group. */
    public int pollAndProcess(Consumer<ReceivedMessage> handler) {
        return pollAndProcess(properties.groupId(), handler);
    }

    /**
     * Poll once using {@code groupId}, hand each record to {@code handler} on this thread and
     * commit its offset after the handler returns.
     *
     * @return number of records processed and committed
     * @throws ProcessingException if the handler fails; offsets from the failed record onwards are not committed
     */
    public int pollAndProcess(String groupId, Consumer<ReceivedMessage> handler) {
        Assert.isTrue(StringUtils.hasText(groupId), "groupId must not be blank");
        Assert.isTrue(StringUtils.hasText(properties.topic()), "app.polling-consumer.topic must be set");
        Assert.notNull(handler, "handler must not be null");

        var overrides = new Properties();
        overrides.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.maxPollRecords());
        overrides.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        var clientIdSuffix = "-poll-" + UUID.randomUUID().toString().substring(0, 8);

        try (var consumer = consumerFactory.createConsumer(groupId, null, clientIdSuffix, overrides)) {
            consumer.subscribe(List.of(properties.topic()));

            var records = poll(consumer);
            int processed = 0;
            for (var record : records) {
                var tp = new TopicPartition(record.topic(), record.partition());
                if (record.headers().lastHeader(KafkaUtils.KEY_DESERIALIZER_EXCEPTION_HEADER) != null) {
                    // Poison pill: skip it (and ack) rather than blocking the partition forever
                    log.error("Skipping record with undeserializable key. group={}, topic={}, partition={}, offset={}",
                            groupId, record.topic(), record.partition(), record.offset());
                    commit(consumer, tp, record.offset());
                    continue;
                }
                try {
                    handler.accept(toMessage(record));
                } catch (RuntimeException e) {
                    log.error("Handler failed; offset not committed. group={}, topic={}, partition={}, offset={}",
                            groupId, record.topic(), record.partition(), record.offset(), e);
                    throw new ProcessingException(record.topic(), record.partition(), record.offset(), e);
                }
                // Manual ack: commit only after successful processing
                commit(consumer, tp, record.offset());
                processed++;
            }
            log.debug("Polled {} record(s), processed {} for group {}", records.count(), processed, groupId);
            return processed;
        }
    }

    /**
     * The first polls after {@code subscribe()} usually return nothing while the consumer joins the
     * group, so keep polling briefly until partitions are assigned, then do one regular poll.
     */
    private ConsumerRecords<String, byte[]> poll(org.apache.kafka.clients.consumer.Consumer<String, byte[]> consumer) {
        var deadline = System.nanoTime() + properties.assignmentTimeout().toNanos();
        var records = ConsumerRecords.<String, byte[]>empty();
        while (records.isEmpty() && consumer.assignment().isEmpty() && System.nanoTime() < deadline) {
            records = consumer.poll(ASSIGNMENT_POLL_INTERVAL);
        }
        if (records.isEmpty() && !consumer.assignment().isEmpty()) {
            records = consumer.poll(properties.pollTimeout());
        }
        return records;
    }

    private static void commit(org.apache.kafka.clients.consumer.Consumer<String, byte[]> consumer,
                               TopicPartition tp, long offset) {
        consumer.commitSync(Map.of(tp, new OffsetAndMetadata(offset + 1)));
    }

    private static ReceivedMessage toMessage(ConsumerRecord<String, byte[]> record) {
        var headers = new LinkedHashMap<String, byte[]>();
        for (Header header : record.headers()) {
            headers.put(header.key(), header.value());
        }
        return new ReceivedMessage(record.topic(), record.partition(), record.offset(),
                record.key(), record.value(), headers);
    }

    public static class ProcessingException extends RuntimeException {
        public ProcessingException(String topic, int partition, long offset, Throwable cause) {
            super("Failed to process record topic=%s, partition=%d, offset=%d".formatted(topic, partition, offset), cause);
        }
    }
}
