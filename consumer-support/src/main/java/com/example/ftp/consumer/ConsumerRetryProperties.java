package com.example.ftp.consumer;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Bounded retry policy for TRANSIENT failures (prefix {@code consumer.retry}).
 * Defaults: 0.5s, 1s, 2s, 4s, so 4 retries (5 attempts) over about 7.5s, then dead-letter.
 *
 * <p>Retries are BLOCKING: the partition waits while one record is retried. That keeps
 * per-account ordering, which the ledger depends on. The total retry time must stay well below
 * {@code max.poll.interval.ms} (5 min default), or the consumer would be kicked out of the group.
 */
@ConfigurationProperties("consumer.retry")
public record ConsumerRetryProperties(
        Duration initialInterval,
        double multiplier,
        Duration maxInterval,
        int maxRetries) {

    public ConsumerRetryProperties {
        if (initialInterval == null) {
            initialInterval = Duration.ofMillis(500);
        }
        if (multiplier <= 0) {
            multiplier = 2.0;
        }
        if (maxInterval == null) {
            maxInterval = Duration.ofSeconds(5);
        }
        if (maxRetries <= 0) {
            maxRetries = 4;
        }
    }
}
