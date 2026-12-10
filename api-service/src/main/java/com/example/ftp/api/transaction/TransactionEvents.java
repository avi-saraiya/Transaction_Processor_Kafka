package com.example.ftp.api.transaction;

import com.example.ftp.events.TransactionCreatedEvent;
import java.util.UUID;

/** Maps the persisted transaction to its versioned event contract. */
public final class TransactionEvents {

    private TransactionEvents() {
    }

    public static TransactionCreatedEvent created(Transaction t, UUID eventId) {
        return new TransactionCreatedEvent(
                eventId.toString(),
                TransactionCreatedEvent.EVENT_TYPE,
                TransactionCreatedEvent.SCHEMA_VERSION,
                t.transactionId(),
                t.accountId(),
                t.type(),
                // Currency scale (2) for CAD. The DB column is NUMERIC(19,4). setScale throws rather than round.
                t.amount().setScale(2),
                t.currency(),
                t.merchant(),
                t.occurredAt(),
                null); // stamped by the publisher at send time
    }
}
