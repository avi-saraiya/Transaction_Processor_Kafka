package com.example.ftp.ledger;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Test helper. It plays the role of api-service and its outbox publisher: it inserts the source-of-truth
 * transaction row, then publishes the matching event to Kafka (key = accountId).
 */
public final class LedgerTestSupport {

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json = JsonMapper.builder().build();

    public LedgerTestSupport(JdbcClient jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    public static String uid() {
        return UUID.randomUUID().toString().substring(0, 12);
    }

    /** Inserts a PENDING_PROCESSING transaction row and returns its matching event (not yet sent). */
    public TransactionCreatedEvent givenTransaction(String accountId, TransactionType type, String amount) {
        String txn = "txn-" + uid();
        jdbc.sql("""
                        INSERT INTO transactions (transaction_id, idempotency_key, request_hash, account_id, type,
                                                  amount, currency, occurred_at, status)
                        VALUES (:id, :key, repeat('a', 64), :account, :type, :amount, 'CAD', now(),
                                'PENDING_PROCESSING')
                        """)
                .param("id", txn).param("key", "key-" + txn).param("account", accountId)
                .param("type", type.name()).param("amount", new BigDecimal(amount))
                .update();
        return new TransactionCreatedEvent(UUID.randomUUID().toString(), TransactionCreatedEvent.EVENT_TYPE,
                TransactionCreatedEvent.SCHEMA_VERSION, txn, accountId, type, new BigDecimal(amount), "CAD",
                "Test Merchant", Instant.parse("2026-12-10T15:00:00Z"), Instant.now());
    }

    public void publish(TransactionCreatedEvent event) {
        publishRaw(event.accountId(), json.writeValueAsString(event));
    }

    public void publishRaw(String key, String value) {
        kafka.send(Topics.TRANSACTIONS_CREATED, key, value).join();
    }

    public BigDecimal balance(String accountId) {
        return jdbc.sql("SELECT balance FROM accounts WHERE account_id = :id")
                .param("id", accountId).query(BigDecimal.class).single();
    }

    public int entryCount(String transactionId) {
        return jdbc.sql("SELECT count(*) FROM ledger_entries WHERE transaction_id = :id")
                .param("id", transactionId).query(Integer.class).single();
    }

    public String status(String transactionId) {
        return jdbc.sql("SELECT status FROM transactions WHERE transaction_id = :id")
                .param("id", transactionId).query(String.class).single();
    }
}
