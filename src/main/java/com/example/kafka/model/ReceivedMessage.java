package com.example.kafka.model;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * A record handed to a {@link com.example.kafka.service.PollingConsumerService} handler.
 * Header values are kept as raw bytes since headers may be binary; when a header key repeats,
 * the last value wins (same as {@code Headers.lastHeader}).
 */
public record ReceivedMessage(
        String topic,
        int partition,
        long offset,
        String key,
        byte[] value,
        Map<String, byte[]> headers) {

    public ReceivedMessage {
        headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    /** Header value decoded as UTF-8. */
    public Optional<String> header(String name) {
        return Optional.ofNullable(headers.get(name))
                .map(v -> new String(v, StandardCharsets.UTF_8));
    }

    /** Payload decoded as UTF-8. */
    public String valueAsString() {
        return value == null ? null : new String(value, StandardCharsets.UTF_8);
    }
}
