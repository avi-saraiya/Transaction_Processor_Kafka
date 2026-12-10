package com.example.ftp.events;

/**
 * Kafka record header names. Headers let consumers route or reject a message (wrong type or
 * unsupported version) before they parse the payload.
 */
public final class EventHeaders {

    public static final String EVENT_ID = "eventId";
    public static final String EVENT_TYPE = "eventType";
    public static final String SCHEMA_VERSION = "schemaVersion";

    private EventHeaders() {
    }
}
