package com.example.ftp.api.transaction;

import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;

/** A row of the {@code transactions} table. */
public record Transaction(
        String transactionId,
        String idempotencyKey,
        String requestHash,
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
}
