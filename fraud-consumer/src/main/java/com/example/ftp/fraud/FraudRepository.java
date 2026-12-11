package com.example.ftp.fraud;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Access to {@code fraud_results}, the ONLY table this service reads or writes. */
@Repository
public class FraudRepository {

    private final JdbcClient jdbc;

    public FraudRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public boolean exists(String transactionId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM fraud_results WHERE transaction_id = :id)")
                .param("id", transactionId).query(Boolean.class).single();
    }

    /** History built from this service's own earlier results, measured in event time. */
    public FraudRules.AccountHistory history(String accountId, Instant occurredAt, Duration window) {
        return jdbc.sql("""
                        SELECT count(*) FILTER (WHERE occurred_at >  :windowStart
                                                  AND occurred_at <= :occurredAt) AS recent,
                               count(*)                                           AS total,
                               avg(amount)                                        AS average
                          FROM fraud_results
                         WHERE account_id = :account
                        """)
                .param("account", accountId)
                .param("occurredAt", Timestamp.from(occurredAt))
                .param("windowStart", Timestamp.from(occurredAt.minus(window)))
                .query((rs, n) -> new FraudRules.AccountHistory(rs.getInt("recent"), rs.getInt("total"),
                        rs.getBigDecimal("average")))
                .single();
    }

    /** @return false if a result for this transaction already exists */
    public boolean insert(String transactionId, UUID eventId, String accountId, BigDecimal amount,
            Instant occurredAt, FraudRules.Assessment a, int partition, long offset) {
        return jdbc.sql("""
                        INSERT INTO fraud_results (transaction_id, event_id, account_id, amount, occurred_at,
                                                   risk_score, decision, reason, kafka_partition, kafka_offset)
                        VALUES (:txn, :eventId, :account, :amount, :occurredAt, :score, :decision, :reason,
                                :partition, :offset)
                        ON CONFLICT (transaction_id) DO NOTHING
                        """)
                .param("txn", transactionId)
                .param("eventId", eventId)
                .param("account", accountId)
                .param("amount", amount)
                .param("occurredAt", Timestamp.from(occurredAt))
                .param("score", a.riskScore())
                .param("decision", a.decision().name())
                .param("reason", a.reasonText().length() > 1000 ? a.reasonText().substring(0, 1000) : a.reasonText())
                .param("partition", partition)
                .param("offset", offset)
                .update() == 1;
    }
}
