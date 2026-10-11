package com.example.kafka.controller;

import org.springframework.util.backoff.ExponentialBackOff;

import java.util.List;

public final class ConsumerRetryPolicy {

    private ConsumerRetryPolicy() {
    }

    // Add business exception not to retry
    public static final List<Class<? extends Exception>> NOT_RETRYABLE = List.of();

    public static ExponentialBackOff backOff() {
        ExponentialBackOff backOff = new ExponentialBackOff(1_000L, 2.0);
        backOff.setMaxInterval(30_000L);
        backOff.setMaxAttempts(3);
        return backOff;
    }

    /** Whether {@code failure}, or anything that caused it, is {@link #NOT_RETRYABLE}. */
    static boolean retryable(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            for (Class<? extends Exception> type : NOT_RETRYABLE) {
                if (type.isInstance(cause)) {
                    return false;
                }
            }
        }
        return true;
    }
}
