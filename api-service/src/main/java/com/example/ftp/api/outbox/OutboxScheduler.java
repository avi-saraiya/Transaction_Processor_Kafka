package com.example.ftp.api.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Drives {@link OutboxPublisher} on a fixed delay. A fixed delay (not a fixed rate) means a new
 * cycle starts only after the previous one ends, so cycles in one instance never overlap.
 * Disabled with {@code outbox.publisher.enabled=false}; integration tests call the publisher directly.
 */
@Component
@EnableScheduling
@ConditionalOnProperty(prefix = "outbox.publisher", name = "enabled", havingValue = "true", matchIfMissing = true)
public class OutboxScheduler {

    private static final Logger log = LoggerFactory.getLogger(OutboxScheduler.class);

    private final OutboxPublisher publisher;

    public OutboxScheduler(OutboxPublisher publisher) {
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${outbox.publisher.poll-interval-ms:200}")
    public void run() {
        try {
            // Drain quickly while there is a backlog: keep going while batches come back full or partly full.
            OutboxPublisher.CycleResult result;
            do {
                result = publisher.publishPending();
            } while (result.claimed() > 0 && result.failed() == 0);
        } catch (RuntimeException e) {
            // e.g. DB unavailable during the claim. Never let the scheduler thread die. Try again next tick.
            log.error("Outbox publishing cycle failed", e);
        }
    }
}
