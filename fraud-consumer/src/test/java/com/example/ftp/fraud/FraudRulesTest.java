package com.example.ftp.fraud;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import com.example.ftp.fraud.FraudRules.AccountHistory;
import com.example.ftp.fraud.FraudRules.Decision;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/** Pure unit tests: same input, same output, no Spring, no database. */
class FraudRulesTest {

    private final FraudRules rules = new FraudRules(new FraudProperties(
            new FraudProperties.Rules(
                    new FraudProperties.LargeAmount(new BigDecimal("1000.00"), 60),
                    new FraudProperties.Velocity(Duration.ofMinutes(10), 5, 40),
                    new FraudProperties.UnusualSize(new BigDecimal("5"), 3, 30)),
            new FraudProperties.Decision(40, 70)));

    private static TransactionCreatedEvent event(String amount) {
        return new TransactionCreatedEvent("0b6f5f8e-6a3e-4c55-9d1e-2b2a4f0c9a11", "TransactionCreated", 1,
                "txn-1", "acct-1", TransactionType.DEBIT, new BigDecimal(amount), "CAD", "Shop",
                Instant.parse("2026-12-10T15:00:00Z"), null);
    }

    private static final AccountHistory NO_HISTORY = new AccountHistory(0, 0, null);

    @Test
    void ordinaryTransactionIsLowRisk() {
        var a = rules.evaluate(event("42.75"), NO_HISTORY);
        assertThat(a.riskScore()).isZero();
        assertThat(a.decision()).isEqualTo(Decision.LOW_RISK);
        assertThat(a.reasonText()).isEqualTo("No rules triggered");
    }

    @Test
    void largeAmountAloneMeansReview() {
        var a = rules.evaluate(event("1000.01"), NO_HISTORY);
        assertThat(a.riskScore()).isEqualTo(60);
        assertThat(a.decision()).isEqualTo(Decision.REVIEW);
        assertThat(a.reasonText()).startsWith("LARGE_AMOUNT: 1000.01 > 1000");
    }

    @Test
    void thresholdItselfDoesNotTrigger() {
        assertThat(rules.evaluate(event("1000.00"), NO_HISTORY).riskScore()).isZero();
    }

    @Test
    void velocityTriggersWhenWindowAlreadyHoldsMaxTransactions() {
        assertThat(rules.evaluate(event("10"), new AccountHistory(4, 4, new BigDecimal("10"))).riskScore()).isZero();
        var a = rules.evaluate(event("10"), new AccountHistory(5, 5, new BigDecimal("10")));
        assertThat(a.riskScore()).isEqualTo(40);
        assertThat(a.reasonText()).contains("VELOCITY: 6 transactions within PT10M (limit 5)");
    }

    @Test
    void unusualSizeNeedsEnoughHistory() {
        // 100 > 5 x 10, but only 2 past transactions: no profile yet
        assertThat(rules.evaluate(event("100"), new AccountHistory(0, 2, new BigDecimal("10"))).riskScore()).isZero();
        var a = rules.evaluate(event("100"), new AccountHistory(0, 3, new BigDecimal("10")));
        assertThat(a.riskScore()).isEqualTo(30);
        assertThat(a.reasonText()).contains("UNUSUAL_SIZE: 100 > 5x account average 10.00");
    }

    @Test
    void combinedRulesEscalateToHighRiskAndScoreIsCapped() {
        var a = rules.evaluate(event("5000"), new AccountHistory(9, 9, new BigDecimal("20")));
        // 60 + 40 + 30 = 130, capped at 100
        assertThat(a.riskScore()).isEqualTo(100);
        assertThat(a.decision()).isEqualTo(Decision.HIGH_RISK);
        assertThat(a.reasons()).hasSize(3);
    }

    @Test
    void evaluationIsDeterministic() {
        var h = new AccountHistory(5, 7, new BigDecimal("12.34"));
        assertThat(rules.evaluate(event("2000"), h)).isEqualTo(rules.evaluate(event("2000"), h));
    }
}
