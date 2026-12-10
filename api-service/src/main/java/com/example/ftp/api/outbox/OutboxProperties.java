package com.example.ftp.api.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings for the outbox publisher (prefix {@code outbox.publisher}).
 *
 * @param enabled         run the scheduled publisher. Tests turn it off and call it directly.
 * @param pollIntervalMs  delay between polling cycles
 * @param batchSize       maximum rows claimed per cycle
 * @param lease           how long a claim stays valid; must exceed the worst-case batch duration
 * @param sendTimeout     how long to wait for one broker acknowledgement
 * @param initialBackoff  delay before the first retry; doubles on each attempt
 * @param maxBackoff      backoff ceiling
 * @param maxAttempts     after this many failed attempts the row is parked for an operator
 */
@ConfigurationProperties("outbox.publisher")
public record OutboxProperties(
        boolean enabled,
        long pollIntervalMs,
        int batchSize,
        Duration lease,
        Duration sendTimeout,
        Duration initialBackoff,
        Duration maxBackoff,
        int maxAttempts) {
}
