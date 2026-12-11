package com.example.ftp.fraud;

import java.math.BigDecimal;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Configurable thresholds for the educational fraud rules (prefix {@code fraud}). */
@ConfigurationProperties("fraud")
public record FraudProperties(Rules rules, Decision decision) {

    public record Rules(LargeAmount largeAmount, Velocity velocity, UnusualSize unusualSize) {
    }

    /** Any transaction above {@code threshold}. */
    public record LargeAmount(BigDecimal threshold, int score) {
    }

    /** Too many transactions for one account inside {@code window} (event time). */
    public record Velocity(Duration window, int maxTransactions, int score) {
    }

    /** Amount far above the account's own average: a crude synthetic "profile". */
    public record UnusualSize(BigDecimal ratio, int minHistory, int score) {
    }

    /** Score thresholds that turn a 0..100 score into a decision. */
    public record Decision(int reviewAt, int highRiskAt) {
    }
}
