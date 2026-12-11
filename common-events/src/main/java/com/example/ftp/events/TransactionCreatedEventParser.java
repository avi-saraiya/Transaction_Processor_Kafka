package com.example.ftp.events;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a raw Kafka record value into a validated {@link TransactionCreatedEvent}. Every consumer
 * uses this one class, so they all accept and reject exactly the same payloads.
 *
 * <p>Records arrive as plain strings and are parsed here, which makes a malformed payload an
 * explicit {@link InvalidEventException} (a permanent failure) instead of an opaque deserializer error.
 */
public final class TransactionCreatedEventParser {

    private final JsonMapper json;

    public TransactionCreatedEventParser(JsonMapper base) {
        // Tolerant reader: ignore fields we don't know. A producer may add optional fields in a
        // backward-compatible schema change without breaking consumers that have not been redeployed.
        this.json = base.rebuild().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
    }

    public TransactionCreatedEvent parse(String value) {
        if (value == null || value.isBlank()) {
            throw new InvalidEventException("Empty Kafka record value");
        }
        TransactionCreatedEvent event;
        try {
            event = json.readValue(value, TransactionCreatedEvent.class);
        } catch (JacksonException e) {
            throw new InvalidEventException("Malformed TransactionCreated JSON: " + e.getOriginalMessage(), e);
        }
        return TransactionCreatedEventValidator.requireValid(event);
    }
}
