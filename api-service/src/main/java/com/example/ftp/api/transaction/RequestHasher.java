package com.example.ftp.api.transaction;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Computes a fingerprint of the request's business content so the API can tell an identical
 * retry apart from reuse of an idempotency key with different content.
 *
 * <p>The input is canonicalised first, so semantically equal requests hash the same:
 * amounts are normalised (42.5 == 42.50), and timestamps are written as UTC ISO-8601.
 */
public final class RequestHasher {

    private RequestHasher() {
    }

    public static String hash(CreateTransactionRequest r) {
        String canonical = String.join("|",
                r.transactionId(),
                r.accountId(),
                r.type().name(),
                canonicalAmount(r.amount()),
                r.currency(),
                Objects.toString(r.merchant(), ""),
                r.occurredAt().toString());
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every JVM", e);
        }
    }

    static String canonicalAmount(BigDecimal amount) {
        return amount.stripTrailingZeros().toPlainString();
    }
}
