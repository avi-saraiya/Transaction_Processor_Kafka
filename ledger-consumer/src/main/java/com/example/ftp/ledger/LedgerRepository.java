package com.example.ftp.ledger;

import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Explicit-SQL access to accounts, transactions and ledger_entries for the ledger consumer. */
@Repository
public class LedgerRepository {

    public record AccountRow(String accountId, String currency, BigDecimal balance) {
    }

    public record TransactionRow(String transactionId, String accountId, TransactionType type, BigDecimal amount,
            String currency, String status) {
    }

    public record EntryRow(String transactionId, String accountId, TransactionType entryType, BigDecimal amount,
            UUID eventId) {
    }

    private final JdbcClient jdbc;

    public LedgerRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Locks the account row until the surrounding transaction ends. All work on one account is
     * serialised, even if two consumers briefly process the same partition during a rebalance.
     * The duplicate check that follows is therefore race-free.
     */
    public Optional<AccountRow> lockAccount(String accountId) {
        return jdbc.sql("SELECT account_id, currency, balance FROM accounts WHERE account_id = :id FOR UPDATE")
                .param("id", accountId)
                .query((rs, n) -> new AccountRow(rs.getString(1), rs.getString(2), rs.getBigDecimal(3)))
                .optional();
    }

    /** Locks the transaction row. Always called AFTER lockAccount: a fixed lock order prevents deadlocks. */
    public Optional<TransactionRow> lockTransaction(String transactionId) {
        return jdbc.sql("""
                        SELECT transaction_id, account_id, type, amount, currency, status
                          FROM transactions WHERE transaction_id = :id FOR UPDATE
                        """)
                .param("id", transactionId)
                .query((rs, n) -> new TransactionRow(rs.getString(1), rs.getString(2),
                        TransactionType.valueOf(rs.getString(3)), rs.getBigDecimal(4), rs.getString(5),
                        rs.getString(6)))
                .optional();
    }

    public Optional<EntryRow> findEntry(String transactionId) {
        return jdbc.sql("""
                        SELECT transaction_id, account_id, entry_type, amount, event_id
                          FROM ledger_entries WHERE transaction_id = :id
                        """)
                .param("id", transactionId)
                .query((rs, n) -> new EntryRow(rs.getString(1), rs.getString(2),
                        TransactionType.valueOf(rs.getString(3)), rs.getBigDecimal(4),
                        rs.getObject(5, UUID.class)))
                .optional();
    }

    /** @return false if an entry for this transaction already exists (UNIQUE transaction_id). */
    public boolean insertEntry(String transactionId, UUID eventId, String accountId, TransactionType type,
            BigDecimal amount, BigDecimal balanceAfter, int partition, long offset) {
        return jdbc.sql("""
                        INSERT INTO ledger_entries (transaction_id, event_id, account_id, entry_type, amount,
                                                    balance_after, kafka_partition, kafka_offset)
                        VALUES (:txn, :eventId, :account, :type, :amount, :balanceAfter, :partition, :offset)
                        ON CONFLICT (transaction_id) DO NOTHING
                        """)
                .param("txn", transactionId)
                .param("eventId", eventId)
                .param("account", accountId)
                .param("type", type.name())
                .param("amount", amount)
                .param("balanceAfter", balanceAfter)
                .param("partition", partition)
                .param("offset", offset)
                .update() == 1;
    }

    public void updateBalance(String accountId, BigDecimal newBalance) {
        jdbc.sql("UPDATE accounts SET balance = :balance, updated_at = now() WHERE account_id = :id")
                .param("balance", newBalance)
                .param("id", accountId)
                .update();
    }

    /** Moves a transaction to a final ledger outcome. Never overwrites an earlier final outcome. */
    public void markTransaction(String transactionId, String status, String reason) {
        jdbc.sql("""
                        UPDATE transactions SET status = :status, status_reason = :reason, updated_at = now()
                         WHERE transaction_id = :id AND status IN ('ACCEPTED', 'PENDING_PROCESSING')
                        """)
                .param("status", status)
                .param("reason", reason)
                .param("id", transactionId)
                .update();
    }
}
