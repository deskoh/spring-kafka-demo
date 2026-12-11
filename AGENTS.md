# AGENTS.md

## Overview

Spring Boot playground for exploring Spring for Apache Kafka: producing/consuming
JSON and plain-text messages, polymorphic deserialization by topic, message
filtering, manual acknowledgment, dead-letter topics, and manual listener
start/stop. Not a production service — code is intentionally full of commented-out
alternatives that demonstrate different Spring Kafka configurations.

- Java 21 (toolchain), Spring Boot 4.0.7 (`spring-boot-starter-kafka`, `spring-kafka` 4.0.x), Gradle wrapper.
- Jackson 3 (`tools.jackson`) is the JSON stack; Kafka JSON serdes are
  `JacksonJsonSerializer` / `JacksonJsonDeserializer`.
- Lombok via `io.freefair.lombok` plugin (mainly `@Slf4j`).
- Gradle project name: `kafka-playground`; app context path: `/api`, port `8080`.

## Build & test

```sh
./gradlew build            # compile + test
./gradlew test             # runs with spring.profiles.active=test
./gradlew bootRun          # needs a Kafka broker on localhost:9092
```

- Tests use `@EmbeddedKafka` on a random port (see `ProducerTest`); no external
  broker needed for `./gradlew test`. The `test` profile loads
  `application-test.yaml`, which points `spring.kafka.bootstrap-servers` at
  `${spring.embedded.kafka.brokers}`.
- On Windows use `gradlew.bat`.

## Running locally

```sh
docker compose up -d       # Kafka 4.0.0 KRaft broker on localhost:9092, 3 default partitions
./gradlew bootRun
```

## Layout

- `controller/ProduceController` — `POST /api/produce?topic=<t>` (JSON map, plain
  text, `/greeting`, `/farewell`).
- `controller/ConsumeController` — `PUT /api/consume/start|stop` toggles the
  manually-controlled `default` listener; `POST /api/consume/poll[?groupId=]`
  runs one `PollingConsumerService` poll on the request thread.
- `service/Producer` — thin `KafkaTemplate` wrapper.
- `service/Consumer` — multiple `@KafkaListener`s showing manual ack, filtering,
  a custom container factory, and `determineType` for type resolution by topic.
- `service/MultiConsumer` — class-level `@KafkaListener` with `@KafkaHandler`
  methods dispatched by payload type; also a `ParseStringDeserializer` parser.
- `config/KafkaConfig` — `NewTopic` bean, `DefaultErrorHandler` + DLT recoverer,
  custom `ConcurrentKafkaListenerContainerFactory` beans.
- `service/PollingConsumerService` — polls `app.polling-consumer.topic` on the
  caller's thread (no listener container), exposes headers via
  `model/ReceivedMessage`, and `commitSync`s each record after the handler
  returns. One consumer per call (`KafkaConsumer` isn't thread-safe). Config:
  `config/PollingConsumerProperties` (`app.polling-consumer.*`).
- `model/Greeting`, `model/Farewell` — DTOs.

## Conventions

- Deserialization config lives in `application.yaml` (keys like
  `spring.json.value.type.method`, `spring.deserializer.value.delegate.class`).
  Alternatives are left commented in-place — keep that style when adding examples.
- Consumers use `ack-mode: manual_immediate` and call `ack.acknowledge()`
  explicitly. `enable-auto-commit` is false.
- `spring.devtools.restart` is disabled on purpose — `@KafkaHandler` reflection
  breaks under the devtools classloader.
- `Notes.md` is hand-written reference material on Kafka concepts; keep it in sync
  when behavior demonstrated by the code changes.

## Notes for agents

- The parent directory `D:\code\github\deskoh\CLAUDE.md` is an unrelated LLM-wiki
  project; it does not apply here.
- No CI, no linter config. Match existing formatting (4-space indent, `var` for
  locals).
