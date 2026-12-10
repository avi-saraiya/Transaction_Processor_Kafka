package com.example.ftp.api.transaction;

import com.example.ftp.events.TransactionType;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Incoming HTTP request body for POST /api/v1/transactions.
 *
 * <p>Money is {@link BigDecimal} (exact decimal), never double/float: 0.1 + 0.2 != 0.3 in
 * binary floating point. There is deliberately no "balance" field. The server never trusts a
 * client-supplied balance, and unknown JSON fields are rejected.
 */
public record CreateTransactionRequest(

        @NotBlank
        @Size(max = 64)
        @Pattern(regexp = "[A-Za-z0-9._-]+", message = "may contain only letters, digits, '.', '_' and '-'")
        String transactionId,

        @NotBlank
        @Size(max = 128)
        String idempotencyKey,

        @NotBlank
        @Size(max = 64)
        String accountId,

        @NotNull
        TransactionType type,

        @NotNull
        @DecimalMin(value = "0", inclusive = false, message = "must be greater than zero")
        @DecimalMax(value = "1000000.00", message = "must not exceed 1,000,000.00 in this simulation")
        @Digits(integer = 13, fraction = 2, message = "must have at most 2 decimal places")
        BigDecimal amount,

        @NotBlank
        @Pattern(regexp = "CAD", message = "only CAD is supported in this version")
        String currency,

        @Size(max = 200)
        String merchant,

        /* ISO-8601 instant, e.g. 2026-12-10T15:00:00Z. Unparseable values are rejected with 400. */
        @NotNull
        Instant occurredAt) {
}
