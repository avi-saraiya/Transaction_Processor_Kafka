package com.example.ftp.api.transaction;

import com.example.ftp.events.TransactionType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Explicit-SQL data access for the {@code transactions} table. */
@Repository
public class TransactionRepository {

    private static final String SELECT_COLUMNS = """
            SELECT transaction_id, idempotency_key, request_hash, account_id, type, amount, currency,
                   merchant, occurred_at, status, status_reason, created_at, updated_at
            FROM transactions
            """;

    private final JdbcClient jdbc;

    public TransactionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Inserts the transaction unless it would violate a unique constraint: the primary key
     * (transaction_id) or the idempotency_key.
     *
     * <p>{@code ON CONFLICT DO NOTHING} turns a duplicate into "0 rows inserted" instead of an
     * exception. That matters in PostgreSQL, because an error aborts the whole surrounding
     * transaction, and later (Milestone 3) the outbox insert shares that transaction.
     * Under concurrency, a second insert with the same key waits for the first to commit,
     * then inserts nothing.
     *
     * @return true if a new row was inserted, false if a conflicting row already exists
     */
    public boolean insertIfAbsent(Transaction t) {
        int rows = jdbc.sql("""
                        INSERT INTO transactions (transaction_id, idempotency_key, request_hash, account_id,
                                                  type, amount, currency, merchant, occurred_at, status)
                        VALUES (:transactionId, :idempotencyKey, :requestHash, :accountId,
                                :type, :amount, :currency, :merchant, :occurredAt, :status)
                        ON CONFLICT DO NOTHING
                        """)
                .param("transactionId", t.transactionId())
                .param("idempotencyKey", t.idempotencyKey())
                .param("requestHash", t.requestHash())
                .param("accountId", t.accountId())
                .param("type", t.type().name())
                .param("amount", t.amount())
                .param("currency", t.currency())
                .param("merchant", t.merchant())
                .param("occurredAt", Timestamp.from(t.occurredAt()))
                .param("status", t.status().name())
                .update();
        return rows == 1;
    }

    /**
     * ACCEPTED → PENDING_PROCESSING once the event is on Kafka. The {@code status = 'ACCEPTED'} guard
     * keeps a status from moving backwards. The ledger may already have marked the transaction
     * PROCESSED before the publisher gets here.
     */
    public void markPendingProcessing(String transactionId) {
        jdbc.sql("""
                        UPDATE transactions SET status = 'PENDING_PROCESSING', updated_at = now()
                         WHERE transaction_id = :id AND status = 'ACCEPTED'
                        """)
                .param("id", transactionId)
                .update();
    }

    public Optional<Transaction> findById(String transactionId) {
        return jdbc.sql(SELECT_COLUMNS + " WHERE transaction_id = :id")
                .param("id", transactionId)
                .query(TransactionRepository::mapRow)
                .optional();
    }

    public Optional<Transaction> findByIdempotencyKey(String idempotencyKey) {
        return jdbc.sql(SELECT_COLUMNS + " WHERE idempotency_key = :key")
                .param("key", idempotencyKey)
                .query(TransactionRepository::mapRow)
                .optional();
    }

    private static Transaction mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new Transaction(
                rs.getString("transaction_id"),
                rs.getString("idempotency_key"),
                rs.getString("request_hash"),
                rs.getString("account_id"),
                TransactionType.valueOf(rs.getString("type")),
                rs.getBigDecimal("amount"),
                rs.getString("currency"),
                rs.getString("merchant"),
                rs.getTimestamp("occurred_at").toInstant(),
                TransactionStatus.valueOf(rs.getString("status")),
                rs.getString("status_reason"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant());
    }
}
