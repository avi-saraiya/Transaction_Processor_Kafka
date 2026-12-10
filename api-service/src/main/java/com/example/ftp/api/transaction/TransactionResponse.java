package com.example.ftp.api.transaction;

import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Outgoing API representation. It is separate from {@link Transaction} so internal columns
 * (request hash, idempotency key) are not exposed and the API contract can evolve on its own.
 */
public record TransactionResponse(
        String transactionId,
        String accountId,
        TransactionType type,
        BigDecimal amount,
        String currency,
        String merchant,
        Instant occurredAt,
        TransactionStatus status,
        String statusReason,
        Instant createdAt,
        Instant updatedAt) {

    /** CAD has 2 minor-unit digits. The DB stores NUMERIC(19,4), but the API shows currency scale. */
    private static final int CURRENCY_SCALE = 2;

    public static TransactionResponse from(Transaction t) {
        // setScale without rounding: it throws if digits would be lost, which validation prevents.
        return new TransactionResponse(t.transactionId(), t.accountId(), t.type(),
                t.amount().setScale(CURRENCY_SCALE),
                t.currency(), t.merchant(), t.occurredAt(), t.status(), t.statusReason(),
                t.createdAt(), t.updatedAt());
    }
}
