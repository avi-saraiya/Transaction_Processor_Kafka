package com.example.ftp.events;

/** Kafka topic names shared by the producer and all consumers. */
public final class Topics {

    /** Accepted transaction events. Keyed by accountId. */
    public static final String TRANSACTIONS_CREATED = "transactions.created";

    /** Events that could not be processed after the retry policy was exhausted. */
    public static final String TRANSACTIONS_CREATED_DLT = "transactions.created.DLT";

    private Topics() {
    }
}
