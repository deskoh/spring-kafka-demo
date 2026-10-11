# Kafka

## Concepts

### Partitions

Kafka organizes messages into topics, and each topic is divided into multiple partitions to enable parallel processing. On the consumer side specifically requires a consumer group with multiple consumers  (see below), or multiple `@KafkaListener` concurrency threads.

Message ordering is guaranteed within a partition, but not across partitions

Each Kafka topic can have its own independent partition count, and partitions are not shared across topics.

### Consumer Group

Consumer Group allows parallel processing of messages within a topic.

It is not possible to have more active consumers in a consumer group than the number of partitions for a topic.

### Consumer Offsets

Kafka stores consumer group offsets in a special internal topic named `__consumer_offsets`.

Use Manual Offset Commit to ensure avoid handling duplicate messages at the expense of speed (sync commits add latency).

Rebalancing and Ordering: If a consumer crashes or leaves the group, Kafka triggers rebalancing, and another consumer is assigned to the partition that the failed consumer was consuming from. During this rebalancing, Kafka ensures that the consumer takes over at the correct offset, maintaining the order.

```properties
# How a consumer group behaves when no initial committed consumer offset is available.
auto.offset.reset=latest

# Time after which inactive group offsets are deleted (default: 7 days)
offsets.retention.minutes=10080

# Determine whether consumer offsets gets committed automatically in the background if at least auto.commit.interval.ms
# (default 5000) has elapsed since the last commit (default: true)  
enable.auto.commit=false

# The frequency in milliseconds that the consumer offsets are committed (written) to offset storage
auto.commit.interval.ms=5000

# Client will automatically store the offset+1 of the message just prior to passing the message to the application.
# The offset is stored in the memory and will be used by the next call to commit() (without explicit offsets specified)
# or the next auto commit. If false and enable.auto.commit=true, the application will manually have to call
# rd_kafka_offset_store() to store the offset to auto commit. (optional).
enable.auto.offset.store=false
```

## Producer

### Idempotent Producer

> Enabled by default from Kafka 3.0 onwards

When `enable.idempotence=true` is set, `acks=all` is also set implicitly to ensure messages sent requires acknowledgement by all in-sync replicas. Overriding `acks` to other values will result in `ConfigException`.

> This does not ensure idempotence at application level if there are network issues between client and application (e.g. invoking application to send the same message twice).

### Producer Partitioning Strategy

From Kafka 2.4 onwards, clients will use Sticky Partitioning to improve batching.

### Producer Retries

Allowing retries without setting `max.in.flight.requests.per.connection=1` might not guarantee message ordering because if two batches are sent to a single partition, and the first fails and is retried but the second succeeds, then the records in the second batch may appear first.

However, if `enable.idempotence=true` is set, the broker will buffer out-of-order messages using sequence number and only commit them in sequence.

## Deserializing Recipes

Wrap deserializer using `ErrorHandlingDeserializer` to handle deserializing errors.

For non-Java producer, type information would not be present in the record headers, so `JacksonJsonDeserializer.VALUE_DEFAULT_TYPE` / `spring.json.value.default.type` needs to be configured to specify fallback type for deserialization of values.

```yml
  kafka:
    # ...
    consumer:
      # Wraps real deserializer for handling bad data (see spring.deserializer.value.delegate.class)
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JacksonJsonDeserializer
        spring.json.value.default.type: java.lang.Object
```

For polymorphism deserialization of a single topic, `ParseStringDeserializer` can be used to configure a static method to determine type. The method must be static and have a signature of either `(String, Headers)` or `(String)`.

```yml
kafka:
    # ...
    consumer:
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.ParseStringDeserializer
        spring.message.value.parser: com.example.kafka.service.MultiConsumer.parser
```

For a more generalized way for determining target type based on topic, `JacksonJsonDeserializer.VALUE_TYPE_METHOD / spring.json.value.type.method` can be configured. The method must be declared as public static, have one of three signatures `(String topic, byte[] data, Headers headers)`, `(byte[] data, Headers headers)` or `(byte[] data)` and return a Jackson `JavaType` (`tools.jackson.databind.JavaType` with Jackson 3).

> `spring.json.value.default.type` can be used as a fallback if the `VALUE_TYPE_METHOD` method returns `null`.

> TODO: See https://docs.spring.io/spring-kafka/reference/kafka/serdes.html#by-topic

```yml
kafka:
    # ...
    consumer:
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JacksonJsonDeserializer
        spring.json.value.type.method: com.example.kafka.service.Consumer.determineType
        spring.json.value.default.type: java.lang.Object
```

```java
private static JavaType greetingType = TypeFactory.createDefaultInstance().constructType(Greeting.class);

private static JavaType farewellType = TypeFactory.createDefaultInstance().constructType(Farewell.class);

public static JavaType determineType(String topic, byte[] data, Headers headers) {
    if ("demo-topic-farewell".compareTo(topic) == 0) {
        return farewellType;
    }
    else if ("demo-topic-greeting".compareTo(topic) == 0) {
        return greetingType;
    }
    // Return null to use spring.json.value.default.type for fallback
    return null;
}
```

## Kafka CLI

```sh
# Create topic
# NOTE: You cannot specify a replication factor greater than the number of brokers you have
./kafka-topics.sh --bootstrap-server localhost:9092 --topic firsttopic --create --partitions 3 --replication-factor 1

# List topics
./kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe topics
./kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic firsttopic
```

## Extra

### Subscribe vs Assign

Other than subscribing using consumer groups, you can also 'assign' to partitions you want to read by using empty group ID.

> For a `@KafkaListener`, if you specify neither groupId nor id, Spring falls back to using the listener's id (or a generated one) as the `group.id` — so with `@KafkaListener` you effectively always get some group id unless you're driving a raw `KafkaConsumer` yourself.

With manual assignment you typically don't need a consumer group at all, so `group.id` can be left unset (or empty). Consequences of running without a `group.id`:

- Automatic offset commits are disabled (`enable.auto.commit` has no effect), and `commitSync()`/`commitAsync()` will fail — you must manage offsets yourself, e.g. in an external store, and `seek()` to them on startup.
- Nothing is written to `__consumer_offsets`, so `offsets.retention.minutes` and offset-based lag monitoring don't apply.

If you *do* set a `group.id` while using `assign()`, you get the best of both: precise control over which partitions this c
onsumer reads, plus the ability to commit offsets to `__consumer_offsets` — but still no rebalancing or coordinator-managed
distribution.

In Spring Kafka, manual assignment is expressed on the listener:

```java
@KafkaListener(id = "reader", topicPartitions = @TopicPartition(
    topic = "demo-topic",
    partitions = { "0", "1" }))
// or with explicit initial offsets:
@KafkaListener(id = "replayer", topicPartitions = @TopicPartition(
    topic = "demo-topic",
    partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "100")))
```

### Listener Concurrency

In Spring Kafka, a `@KafkaListener` is backed by a message listener container. The `ConcurrentKafkaListenerContainerFactory` can create N child containers for a single listener, each with its own `KafkaConsumer` on its own thread — all sharing the same `group.id`.

So one listener method can have several consumers running in parallel without you writing any threading code.

```java
@KafkaListener(id = "demo", topics = "demo-topic", concurrency = "3")
public void handle(MyEvent e) { /* ... */ }

// or globally on the factory:
factory.setConcurrency(3);
```

Or via properties:

```properties
spring.kafka.listener.concurrency=3
```
What actually happens:
- concurrency = 3 → 3 consumers join the group → Kafka's rebalance assigns partitions across them.
- With 6 partitions: each thread gets 2 partitions. With 3 partitions: each gets 1. With 2 partitions: the 3rd thread stays idle (same partition-count ceiling as any consumer group).
- Each thread processes its partitions independently, so records from different partitions are handled in parallel; ordering is still preserved within each partition.

Caveats:
- It only helps if the topic has multiple partitions.
- Setting concurrency higher than the partitions this instance is assigned just wastes threads.
- If you run multiple app instances and use concurrency, the total consumer count across all instances is what shares the partitions — e.g. 2 instances × concurrency=3 = 6 consumers.
- Your listener code must be thread-safe, since it's now invoked from multiple threads concurrently.

### Store vs Commit

enable.auto.offset.store

This is a librdkafka setting (the C client, and therefore all its bindings — Python confluent-kafka, .NET, Go, node-rdkafka, etc.). The Java client has no equivalent — this is why your Notes.md comment marks it "(optional)" and frames it around rd_kafka_offset_store().

The extra layer: "offset store" vs "offset commit"

In librdkafka there are two steps between reading a message and persisting progress:

1. Store — record in the client's in-memory position "I am done with offset N for this partition". This is local, cheap, no network.
2. Commit — send the stored offsets to the broker (__consumer_offsets). Happens via auto-commit every auto.commit.interval.ms, or an explicit commit().

Auto-commit always commits whatever is currently in the offset store. So the offset store is the hand-off point between your code and the commit machinery.

enable.auto.offset.store=true (default)

librdkafka automatically stores offset + 1 for a message the moment that message is handed to your application (returned from consume() / poll()). Combined with enable.auto.commit=true, you get the same "commit on delivery, not on processing" hazard as the Java client — a crash after delivery but before you actually processed the record still advances the committed offset.

enable.auto.offset.store=false

librdkafka stops auto-storing. Now you call the store function when you decide a message is fully processed:

- confluent-kafka Python: consumer.store_offsets(message=msg) (or offsets=[...])
- .NET: consumer.StoreOffset(consumeResult)
- C: rd_kafka_offset_store() / rd_kafka_offsets_store()

Auto-commit stays on and keeps firing every 5 s, but it only ever commits offsets you've explicitly stored.

Why use it — the common pattern

It gives you at-least-once processing while keeping the convenience of periodic background commits, without writing your own commit() calls:

```
c = Consumer({
"group.id": "demo",
"enable.auto.commit": True,          # keep periodic background commits
"enable.auto.offset.store": False,   # but only for offsets I've stored
})

while True:
msg = c.poll(1.0)
if msg is None: continue
if msg.error(): handle_error(msg); continue

    process(msg)              # if this throws / exits, offset was never stored
    c.store_offsets(msg)      # mark done; auto-commit will pick it up later
```

If process() fails or the app crashes, the offset for that message was never stored, so it was never committed → on restart you resume from it.

The three meaningful combinations

┌─────────────┬───────────────────┬────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ auto.commit │ auto.offset.store │                                             Behaviour                                              │
├─────────────┼───────────────────┼────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ true        │ true              │ Fully automatic. Commits imply "delivered", not "processed". Simplest, weakest guarantee.          │
├─────────────┼───────────────────┼────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ true        │ false             │ You store after processing; background timer commits stored offsets. At-least-once with no manual  │
│             │                   │ commit calls. This is the point of the setting.                                                    │
├─────────────┼───────────────────┼────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ false       │ false             │ You store and call commit() yourself. Maximum control (e.g. commit synchronously at batch          │
│             │                   │ boundaries, or transactionally with an external store).                                            │
└─────────────┴───────────────────┴────────────────────────────────────────────────────────────────────────────────────────────────────┘

(auto.commit=false + auto.offset.store=true is legal but pointless — offsets get stored automatically and then just sit there until you manually commit.)

## Reference

[Kafka Advanced Concepts](https://learn.conduktor.io/kafka/kafka-advanced-concepts/)
[Consuming a Kafka Topic Is Easy, Isn’t It?](https://medium.com/juliusbaerengineering/consuming-a-kafka-topic-is-easy-isnt-it-da156c2bc4b2)