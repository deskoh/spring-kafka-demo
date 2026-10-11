# Spring Kafka 4 Producer and Consumer Recipes

This guide is a practical baseline for Spring Boot applications using Spring Kafka 4. It focuses on durable publishing, at-least-once consumption, predictable bean wiring, safe JSON conversion, retries, and dead-letter topics.

## 1. Decide the delivery contract first

Before writing configuration, decide:

- Which service owns the topic and event schema?
- Does a message key need to preserve ordering for an entity such as `orderId`?
- Is the consumer a normal consumer-group member or a standalone notification consumer?
- What should happen after retries are exhausted: publish to a DLT, log and skip, or invoke a compensating action?
- Can the handler safely process the same event more than once?

Spring Kafka and Kafka provide useful delivery guarantees, but the application still needs idempotent business processing.

## 2. Standard producer setup

### 2.1 Recommended producer properties

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      client-id: ${spring.application.name}
      acks: all
      retries: 2147483647
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JacksonJsonSerializer
      properties:
        enable.idempotence: true
        delivery.timeout.ms: 120000
        # Avoid coupling consumers to Java class names in __TypeId__ headers.
        spring.json.add.type.headers: false
```

Important points:

- `acks=all` waits for all in-sync replicas.
- `enable.idempotence=true` prevents duplicate broker writes caused by producer retries during a live producer session.
- `retries` and `delivery.timeout.ms` work together. The timeout bounds the effective retry period.

Kafka producer idempotence does not make the whole business operation exactly once. It does not protect a database write and a Kafka write that happen in separate systems.

### 2.2 Publish an event

```java
@Service
public class OrderEventPublisher {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    public OrderEventPublisher(KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(OrderCreatedEvent event) {
        String topic = "prod.checkout.orders.order-created.v1";

        // Use the entity ID when all events for that entity must stay ordered.
        String key = event.orderId();

        kafkaTemplate.send(topic, key, event);
    }
}
```

Use a `null` key when ordering by entity is not required. Choose the key before production: changing the key changes partition assignment and therefore the ordering behavior.

## 3. Programmatic producer configuration

Use explicit beans when a producer needs a different broker, serializer, client ID, or durability policy. Start from Spring Boot's configured properties so that security and common settings are not duplicated.

```java
@Bean
ProducerFactory<String, Object> secondaryProducerFactory(KafkaProperties kafkaProperties) {
    Map<String, Object> props = kafkaProperties.buildProducerProperties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "other-kafka-broker:9092");

    return new DefaultKafkaProducerFactory<>(props);
}

@Bean
KafkaTemplate<String, Object> secondaryKafkaTemplate(
        @Qualifier("secondaryProducerFactory")
        ProducerFactory<String, Object> producerFactory) {
    return new KafkaTemplate<>(producerFactory);
}
```

Inject the intended template explicitly:

```java
public OrderEventPublisher(
        @Qualifier("secondaryKafkaTemplate")
        KafkaTemplate<String, Object> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
}
```

Spring Boot creates auto-configured beans conditionally. Once multiple producer factories or templates exist, do not rely on generic type inference or bean selection to express intent. Define both templates and use `@Qualifier` at each injection point. Mark the normal producer factory/template `@Primary` when an unqualified dependency is intentionally allowed.

## 4. The database outbox pattern

Do not treat the following as one atomic operation:

```java
orderRepository.save(order);
kafkaTemplate.send(topic, key, event);
```

A crash between these operations can lose the event, or publish an event for a transaction that later rolls back. Use an outbox row in the same database transaction as the business update.

```java
@Transactional
public void createOrder(Order order) {
    orderRepository.save(order);
    outboxRepository.save(new OutboxMessage(
            order.id(),
            "OrderCreated",
            toJson(order)));
}
```

A scheduled publisher can retry rows that remain unpublished:

```java
@Scheduled(fixedDelay = 500)
public void publishOutbox() {
    List<OutboxMessage> batch = outboxRepository.findUnpublished(100);

    for (OutboxMessage message : batch) {
        kafkaTemplate.send(message.topic(), message.key(), message.payload())
                .whenComplete((result, exception) -> {
                    if (exception == null) {
                        outboxRepository.markPublished(message.id());
                    }
                    // On failure, leave the row unpublished for a later retry.
                });
    }
}
```

The publisher is at least once, so consumers must still be idempotent. In a multi-instance deployment, claim or lock outbox rows so that multiple instances do not publish the same row unnecessarily.

## 5. Standard consumer setup

### 5.1 Recommended properties

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      enable-auto-commit: false
      auto-offset-reset: earliest
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.apache.kafka.common.serialization.ByteArrayDeserializer
      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
    listener:
      ack-mode: manual_immediate
```

Configuration notes:

- `spring.kafka.consumer.*` configures the Kafka client and `ConsumerFactory`.
- `spring.kafka.listener.*` configures the Spring listener container and `KafkaListenerContainerFactory`.

Do not put a global `spring.kafka.consumer.group-id` in application properties when the application also has standalone consumers. It can override the empty group ID required for manual partition assignment.


### 5.2 Convert raw JSON using a message converter

For messages produced by multiple languages, avoid relying on Java class names in type headers. Consume the value as `byte[]` and let Spring convert it to the listener method's payload type.

```java
@Bean
RecordMessageConverter messageConverter(JsonMapper jsonMapper) {
    return new ByteArrayJacksonJsonMessageConverter(jsonMapper);
}
```

With this approach, type inference works when `@KafkaListener` is declared on the method:

```java
@KafkaListener(
        topics = "prod.checkout.orders.order-created.v1",
        groupId = "order-processor.prod")
public void onOrderCreated(
        @Payload OrderCreatedEvent event,
        @Header(KafkaHeaders.OFFSET) long offset,
        Acknowledgment acknowledgment) {

    orderService.handle(event);
    acknowledgment.acknowledge();
}
```

The listener must acknowledge only after successful processing. A failure before the acknowledgment leaves the record eligible for redelivery.

Do not use class-level `@KafkaListener` plus `@KafkaHandler` when the converter must infer the payload type from the selected method. The handler method cannot be selected until conversion has already happened.

### 5.3 Deserialization failures

Deserialization can fail before the listener method receives a record. Wrap deserializers that can fail with `ErrorHandlingDeserializer` so Spring can route the failure to the container error handler instead of repeatedly failing the same poll.

`ByteArrayDeserializer` itself normally succeeds for any byte sequence, so it does not need an `ErrorHandlingDeserializer` wrapper.


## 6. Consumer reliability rules

Use the following baseline for normal consumer-group listeners:

| Concern | Baseline | Reason |
|---|---|---|
| Offset commits | `enable-auto-commit=false` | The application controls when processing is complete. |
| Acknowledgment | `MANUAL_IMMEDIATE` | Commit after the successful handler call. |
| New group behavior | `auto-offset-reset=earliest` | Do not skip existing records when a group has no committed offset. |
| Processing model | Synchronous per record | Reduces application-created out-of-order processing. |
| Handler design | Idempotent | Rebalances and retries can redeliver a record. |
| Poll interval | Processing time below `max.poll.interval.ms` | Avoid being removed from the group while processing. |

Kafka preserves order within a partition. Rebalances, retries, slow processing, and application concurrency can still cause a later processing attempt to overtake an earlier one. If state transitions must be monotonic, add application-level fencing or version checks, such as rejecting an event whose version or offset is older than the last applied value.

Keep listener services stateless where possible. Protect mutable shared state, use thread-safe collections, and do not share non-thread-safe formatters such as `SimpleDateFormat` across listener threads.

## 7. Application-level idempotency

Broker idempotence ends at the producer boundary. Consumer processing needs its own deduplication strategy.

```java
@Transactional
public void handle(OrderCreatedEvent event) {
    String deduplicationKey = event.orderId() + ":" + event.eventType();

    if (processedEventRepository.existsByDeduplicationKey(deduplicationKey)) {
        return; // Safe no-op for a duplicate.
    }

    processedEventRepository.save(new ProcessedEvent(deduplicationKey));
    orderService.applyCreatedEvent(event);
}
```

Back the deduplication key with a unique database constraint. Insert the key and apply the business change in the same transaction where possible.

## 8. Retry and dead-letter topic setup

Use fixed or exponential-delay retries for transient failures and publish the record to a DLT after the retry budget is exhausted. Send malformed or non-retryable business messages directly to the DLT.

### 8.1 Dedicated DLT producer

Configure a dedicated template for DLT publishing to preserve the failed raw payload and keeps DLT behavior separate from normal publishing.

```java
@Bean
ProducerFactory<String, byte[]> dltProducerFactory(
        KafkaProperties kafkaProperties,
        @Value("${spring.application.name}") String applicationName) {

    Map<String, Object> props = kafkaProperties.buildProducerProperties();
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    props.put(ProducerConfig.CLIENT_ID_CONFIG, applicationName + "-dlt");
    props.put(ProducerConfig.ACKS_CONFIG, "all");

    return new DefaultKafkaProducerFactory<>(props);
}

@Bean
KafkaTemplate<String, byte[]> dltKafkaTemplate(
        @Qualifier("dltProducerFactory")
        ProducerFactory<String, byte[]> producerFactory) {
    return new KafkaTemplate<>(producerFactory);
}
```

Use `StringSerializer` for the DLT key and `ByteArraySerializer` for the value. The raw-value serializer is especially useful when the normal producer serializes domain objects or when a deserialization failure means no domain object exists.

### 8.2 Error handler and recoverer

```java
@Bean
DefaultErrorHandler errorHandler(
        @Qualifier("dltKafkaTemplate") KafkaTemplate<String, byte[]> dltTemplate) {

    var recoverer = new DeadLetterPublishingRecoverer(
                dltTemplate,
                (record, exception) -> new TopicPartition(
                        record.topic() + ".DLT",
                        record.partition()));

    FixedBackOff backOff = new FixedBackOff(2_000L, 3L);
    DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);

    // Poison messages or invalid business data do not benefit from retries.
    handler.addNotRetryableExceptions(IllegalArgumentException.class);

    // Required when recovered records must be committed with MANUAL_IMMEDIATE.
    handler.setCommitRecovered(true);

    return handler;
}
```

The auto-configured listener container uses a `DefaultErrorHandler` or another `CommonErrorHandler` bean when one is available. If the application defines a custom `KafkaListenerContainerFactory`, set the common error handler explicitly.

For operations, alert on sustained DLT volume. A DLT is a recovery path, not a normal backlog.

## 9. Topic-based type resolution

When a topic can contain different event types and messages a resolver can be used:

```java
public final class TopicTypeResolver {

    private static final JavaType ORDER_TYPE = TypeFactory
            .defaultInstance()
            .constructType(OrderCreatedEvent.class);

    private static final JavaType PAYMENT_TYPE = TypeFactory
            .defaultInstance()
            .constructType(PaymentUpdatedEvent.class);

    public static JavaType resolve(String topic, byte[] data, Headers headers) {
        return switch (topic) {
            case "prod.app.message.order.v1" -> ORDER_TYPE;
            case "prod.app.message.payment.v1" -> PAYMENT_TYPE;
            default -> null;
        };
    }
}
```

Prefer an explicit mapping over trusting arbitrary class names from message headers. If the application uses `JacksonJsonDeserializer` with headers, configure trusted packages narrowly; avoid `*` unless the input is fully trusted.

## 10. Standalone notification consumers

Use a standalone consumer when every application instance must receive every message independently, such as a local notification or cache invalidation listener.

Characteristics:

- Use `groupId = ""`.
- Use explicit partition assignment with `topicPartitions`.
- Do not call `acknowledge()` to commit offsets. There is no consumer group to own committed offsets.
- Messages produced before the consumer connects, or while it is stopped, can be skipped.
- A manually assigned consumer does not participate in group rebalancing.

Partitions must be assigned. If partitions are not known in advance, obtain them from a short-lived consumer using `partitionsFor(topic)` and expose the result through a bean used in a SpEL expression. Keep a separate consumer factory and listener container factory when the standalone consumer needs different properties.

Example using runtime partition assignment:

```java
@KafkaListener(
        groupId = "",
        topicPartitions = @TopicPartition(
                topic = "broadcast-topic",
                partitions = "#{@finder.partitions('broadcast-topic')}",
        containerFactory = "notificationListenerContainerFactory")
public void subscribeMessage(String message) {
    log.info("Message: {}", message);
}

@Bean
public PartitionFinder finder(ConsumerFactory<String, String> consumerFactory) {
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
```


## 11. Multiple consumer factories and listener factories

Spring Boot's auto-configuration commonly creates these beans conditionally:

| Bean | Typical condition | Used by |
|---|---|---|
| `ConsumerFactory` | Missing `ConsumerFactory` bean | Listener container factory |
| `ConcurrentKafkaListenerContainerFactory` | Missing bean named `kafkaListenerContainerFactory` | `@KafkaListener` default |
| `ProducerFactory` | Missing `ProducerFactory` bean | `KafkaTemplate` |
| `KafkaTemplate` | Missing `KafkaTemplate` bean | Producer injection |

When multiple candidates exist, bean names, `@Primary`, qualifiers, and generic assignability all affect resolution. Design the wiring explicitly:

```java
@KafkaListener(
        topics = "broadcast-topic",
        groupId = "",
        containerFactory = "notificationListenerContainerFactory")
public void receive(String message) {
    // ...
}
```

For every custom factory, set the consumer factory, acknowledgment mode, converter, and error handler deliberately rather than assuming the auto-configured factory will inherit them.

## 12. Topic and consumer-group checklist

- Topic ownership and event schema are documented.
- Consumer-group ID is stable and reflects the processing purpose.
- Standalone consumers use an empty group ID and manual partition assignment.
- The message key is selected if per-entity ordering matters.
- The topic has enough partitions for expected parallelism and future instances.
- The listener method is synchronous unless asynchronous processing has an explicit ordering and acknowledgment design.
- Processing is idempotent and has a database uniqueness guard where appropriate.
- `@KafkaListener` is method-level when a message converter infers the payload type.
- Deserialization failures are handled by `ErrorHandlingDeserializer` or a raw-byte strategy.
- Retryable and non-retryable exceptions are classified.
- DLT publishing preserves the failed payload and has an alert.
- DLT behavior is tested for malformed payloads, deserialization failures, and listener exceptions.

## 13. Observability and troubleshooting

During development, enable targeted logging:

```yaml
logging:
  level:
    org.springframework.kafka.listener: DEBUG
    org.apache.kafka.clients.producer: DEBUG
    org.apache.kafka.clients.consumer: INFO
```

Monitor:

- Consumer lag. Warn when lag exceeds the expected processing window and page when it continues growing.
- DLT volume. Sustained volume usually signals a defect, incompatible schema, or bad data.
- Rebalance frequency. Spikes often indicate unstable instances, long processing, heartbeat failures, or deployment churn.
- Producer send failures and retry duration.

With Spring Boot Actuator and Micrometer, enable Kafka client metrics and export them to the platform's metrics system:

```yaml
management:
  metrics:
    enable:
      kafka: true
```

## 14. Minimal implementation path

For a normal Spring Kafka 4 integration, implement in this order:

1. Define the topic, event schema, key, and consumer-group purpose.
2. Add the producer properties and publish with `KafkaTemplate`.
3. Add `enable-auto-commit=false`, `MANUAL_IMMEDIATE`, and a method-level listener.
4. Add a converter or an explicit deserialization strategy.
5. Make the handler idempotent and acknowledge only after success.
6. Add `DefaultErrorHandler`, fixed backoff, and a dedicated DLT template.
7. Add outbox publishing if a database update and Kafka event must stay consistent.
8. Test normal delivery, redelivery, deserialization failure, DLT recovery, and application restart.
