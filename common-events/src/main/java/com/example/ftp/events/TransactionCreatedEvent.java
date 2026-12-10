package com.example.ftp.events;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Kafka event published to {@link Topics#TRANSACTIONS_CREATED} when the API accepts a transaction.
 *
 * <p>This is the <b>event contract</b> between the producer (api-service) and the consumers. It is a
 * separate DTO, not a persistence entity, so the database schema can change without breaking consumers.
 *
 * <ul>
 *   <li>{@code eventId} identifies this <i>event</i>. It stays the same if the event is delivered or
 *       published more than once, so consumers can use it to detect duplicates.</li>
 *   <li>{@code transactionId} identifies the <i>business transaction</i>. One transaction can emit
 *       several event types over its life (created, settled, reversed, ...), each with its own eventId.</li>
 *   <li>{@code schemaVersion} lets consumers detect payload shapes they do not understand.</li>
 *   <li>{@code publishedAt} is stamped by the outbox publisher at send time. It is null in the stored
 *       outbox payload, and a re-publication carries a later value.</li>
 * </ul>
 */
public record TransactionCreatedEvent(
        String eventId,
        String eventType,
        int schemaVersion,
        String transactionId,
        String accountId,
        TransactionType type,
        BigDecimal amount,
        String currency,
        String merchant,
        Instant occurredAt,
        Instant publishedAt) {

    public static final String EVENT_TYPE = "TransactionCreated";
    public static final int SCHEMA_VERSION = 1;

    /** Returns a copy stamped with the time the publisher sent it. */
    public TransactionCreatedEvent withPublishedAt(Instant when) {
        return new TransactionCreatedEvent(eventId, eventType, schemaVersion, transactionId, accountId, type,
                amount, currency, merchant, occurredAt, when);
    }
}
