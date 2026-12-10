package com.example.ftp.ledger;

import com.example.ftp.events.InvalidEventException;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionCreatedEventValidator;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns the raw Kafka value into a validated event. Records arrive as plain strings and are parsed
 * here, so a malformed payload becomes an explicit {@link InvalidEventException} and not an
 * opaque deserializer failure.
 */
@Component
public class EventParser {

    private final JsonMapper json;

    public EventParser(JsonMapper json) {
        // Tolerant reader: ignore fields we don't know. A producer may add optional fields in a
        // compatible schema change without breaking older consumers.
        this.json = json.rebuild().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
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
