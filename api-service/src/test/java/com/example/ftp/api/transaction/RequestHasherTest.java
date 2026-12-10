package com.example.ftp.api.transaction;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class RequestHasherTest {

    private static CreateTransactionRequest request(String amount, String merchant) {
        return new CreateTransactionRequest("txn-1", "key-1", "acct-2001", TransactionType.DEBIT,
                new BigDecimal(amount), "CAD", merchant, Instant.parse("2026-12-10T15:00:00Z"));
    }

    @Test
    void equalContentProducesEqualHash() {
        assertThat(RequestHasher.hash(request("42.75", "Shop")))
                .isEqualTo(RequestHasher.hash(request("42.75", "Shop")));
    }

    @Test
    void amountScaleDoesNotChangeHash() {
        // 42.5 and 42.50 are the same amount of money.
        assertThat(RequestHasher.hash(request("42.5", "Shop")))
                .isEqualTo(RequestHasher.hash(request("42.50", "Shop")));
    }

    @Test
    void differentAmountProducesDifferentHash() {
        assertThat(RequestHasher.hash(request("42.75", "Shop")))
                .isNotEqualTo(RequestHasher.hash(request("42.76", "Shop")));
    }

    @Test
    void nullAndEmptyMerchantAreEquivalent() {
        assertThat(RequestHasher.hash(request("1", null)))
                .isEqualTo(RequestHasher.hash(request("1", "")));
    }

    @Test
    void idempotencyKeyIsNotPartOfTheHash() {
        // The hash fingerprints the business content. The key is what we look it up BY.
        var a = request("10", "Shop");
        var b = new CreateTransactionRequest(a.transactionId(), "another-key", a.accountId(), a.type(),
                a.amount(), a.currency(), a.merchant(), a.occurredAt());
        assertThat(RequestHasher.hash(a)).isEqualTo(RequestHasher.hash(b));
    }

    @Test
    void hashIsHexSha256() {
        assertThat(RequestHasher.hash(request("10", "Shop"))).hasSize(64).matches("[0-9a-f]+");
    }
}
