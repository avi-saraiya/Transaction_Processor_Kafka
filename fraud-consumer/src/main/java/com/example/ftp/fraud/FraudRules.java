package com.example.ftp.fraud;

import com.example.ftp.events.TransactionCreatedEvent;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;

/**
 * Deterministic, configurable, <b>educational</b> fraud rules. They show an independent consumer
 * doing its own processing. They are NOT real fraud detection and must not be presented as such.
 *
 * <p>This is a pure function: same event and same history give the same assessment. No clock,
 * no randomness, no I/O. That makes it trivially unit-testable and replay-stable.
 */
public class FraudRules {

    public enum Decision { LOW_RISK, REVIEW, HIGH_RISK }

    /**
     * Facts about the account's earlier evaluated transactions, measured in event time.
     *
     * @param recentCount   transactions in [occurredAt - window, occurredAt], not counting this one
     * @param historyCount  all earlier evaluated transactions
     * @param averageAmount their average amount (null if none)
     */
    public record AccountHistory(int recentCount, int historyCount, BigDecimal averageAmount) {
    }

    public record Assessment(int riskScore, Decision decision, List<String> reasons) {
        public String reasonText() {
            return reasons.isEmpty() ? "No rules triggered" : String.join("; ", reasons);
        }
    }

    private final FraudProperties props;

    public FraudRules(FraudProperties props) {
        this.props = props;
    }

    public Assessment evaluate(TransactionCreatedEvent event, AccountHistory history) {
        var rules = props.rules();
        int score = 0;
        List<String> reasons = new ArrayList<>();

        if (event.amount().compareTo(rules.largeAmount().threshold()) > 0) {
            score += rules.largeAmount().score();
            reasons.add("LARGE_AMOUNT: " + plain(event.amount()) + " > " + plain(rules.largeAmount().threshold()));
        }

        if (history.recentCount() >= rules.velocity().maxTransactions()) {
            score += rules.velocity().score();
            reasons.add("VELOCITY: " + (history.recentCount() + 1) + " transactions within "
                    + rules.velocity().window() + " (limit " + rules.velocity().maxTransactions() + ")");
        }

        if (history.historyCount() >= rules.unusualSize().minHistory() && history.averageAmount() != null
                && history.averageAmount().signum() > 0) {
            BigDecimal limit = history.averageAmount().multiply(rules.unusualSize().ratio());
            if (event.amount().compareTo(limit) > 0) {
                score += rules.unusualSize().score();
                reasons.add("UNUSUAL_SIZE: " + plain(event.amount()) + " > " + plain(rules.unusualSize().ratio())
                        + "x account average " + history.averageAmount().setScale(2, RoundingMode.HALF_UP).toPlainString());
            }
        }

        score = Math.min(score, 100);
        return new Assessment(score, decide(score), List.copyOf(reasons));
    }

    private Decision decide(int score) {
        if (score >= props.decision().highRiskAt()) {
            return Decision.HIGH_RISK;
        }
        if (score >= props.decision().reviewAt()) {
            return Decision.REVIEW;
        }
        return Decision.LOW_RISK;
    }

    private static String plain(BigDecimal d) {
        return d.stripTrailingZeros().toPlainString();
    }
}
