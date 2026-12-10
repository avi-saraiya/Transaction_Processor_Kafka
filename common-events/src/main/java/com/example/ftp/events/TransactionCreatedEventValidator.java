package com.example.ftp.events;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Structural validation of a {@link TransactionCreatedEvent} on the consumer side. Consumers never
 * trust that the producer was correct: the topic may contain events from an older or buggy
 * producer, or bytes written by hand.
 */
public final class TransactionCreatedEventValidator {

    /** Schema versions this consumer code understands. */
    public static final Set<Integer> SUPPORTED_SCHEMA_VERSIONS = Set.of(1);

    private TransactionCreatedEventValidator() {
    }

    /** @throws InvalidEventException listing every problem found */
    public static TransactionCreatedEvent requireValid(TransactionCreatedEvent e) {
        if (e == null) {
            throw new InvalidEventException("Event payload is empty");
        }
        List<String> problems = new ArrayList<>();
        if (!TransactionCreatedEvent.EVENT_TYPE.equals(e.eventType())) {
            problems.add("eventType must be " + TransactionCreatedEvent.EVENT_TYPE + " but was " + e.eventType());
        }
        if (!SUPPORTED_SCHEMA_VERSIONS.contains(e.schemaVersion())) {
            problems.add("unsupported schemaVersion " + e.schemaVersion());
        }
        requireText(problems, "eventId", e.eventId());
        requireText(problems, "transactionId", e.transactionId());
        requireText(problems, "accountId", e.accountId());
        requireText(problems, "currency", e.currency());
        if (e.type() == null) {
            problems.add("type is required");
        }
        if (e.amount() == null) {
            problems.add("amount is required");
        } else if (e.amount().compareTo(BigDecimal.ZERO) <= 0) {
            problems.add("amount must be > 0");
        }
        if (e.occurredAt() == null) {
            problems.add("occurredAt is required");
        }
        if (!problems.isEmpty()) {
            throw new InvalidEventException("Invalid TransactionCreated event: " + String.join("; ", problems));
        }
        return e;
    }

    private static void requireText(List<String> problems, String field, String value) {
        if (value == null || value.isBlank()) {
            problems.add(field + " is required");
        }
    }
}
