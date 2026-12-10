package com.example.ftp.api.outbox;

import java.time.Instant;
import java.util.UUID;

/** A row of {@code outbox_events}: an event waiting to be (or already) published to Kafka. */
public record OutboxEvent(
        UUID eventId,
        String aggregateId,
        String topic,
        String messageKey,
        String eventType,
        int schemaVersion,
        String payload,
        Instant createdAt,
        int attemptCount) {
}
