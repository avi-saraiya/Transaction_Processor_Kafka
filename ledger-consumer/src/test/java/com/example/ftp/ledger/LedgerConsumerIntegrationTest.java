package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * The ledger consumer running for real: events are published to Kafka, the {@code ledger-service}
 * listener consumes them, and the assertions check PostgreSQL. No sleeps: Awaitility polls with a timeout.
 * Each test uses its own accounts, so balances are not affected by other tests.
 */
@LedgerIntegrationTest
class LedgerConsumerIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Autowired JdbcClient jdbc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired MeterRegistry meters;
    @Autowired org.springframework.transaction.support.TransactionTemplate tx;

    LedgerTestSupport support;

    @BeforeEach
    void setUp() {
        support = new LedgerTestSupport(jdbc, kafka);
    }

    private double outcomeCount(String outcome) {
        return meters.get("ledger.events").tag("outcome", outcome).counter().count();
    }

    @Test
    void creditCreatesExactlyOneEntryAndIncreasesBalance() {
        String account = "acct-1001";
        BigDecimal before = support.balance(account);
        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.CREDIT, "125.50");

        support.publish(event);

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(event.transactionId())));
        assertThat(support.entryCount(event.transactionId())).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(new BigDecimal("125.50")));

        Map<String, Object> entry = jdbc.sql("SELECT * FROM ledger_entries WHERE transaction_id = :id")
                .param("id", event.transactionId()).query().singleRow();
        assertThat(entry.get("entry_type")).isEqualTo("CREDIT");
        assertThat((BigDecimal) entry.get("balance_after")).isEqualByComparingTo(support.balance(account));
        assertThat(entry.get("event_id").toString()).isEqualTo(event.eventId());
    }

    @Test
    void debitDecreasesBalance() {
        String account = "acct-1002";
        BigDecimal before = support.balance(account);
        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.DEBIT, "42.75");

        support.publish(event);

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(event.transactionId())));
        assertThat(support.balance(account)).isEqualByComparingTo(before.subtract(new BigDecimal("42.75")));
    }

    @Test
    void sameEventDeliveredThreeTimesIsAppliedOnce() {
        String account = "acct-1003";
        BigDecimal before = support.balance(account);
        double duplicatesBefore = outcomeCount("duplicate");
        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.DEBIT, "10.00");

        support.publish(event);
        support.publish(event);
        support.publish(event);

        // 1 applied + 2 detected duplicates = all 3 deliveries handled
        await().atMost(TIMEOUT).until(() -> outcomeCount("duplicate") - duplicatesBefore >= 2);
        assertThat(support.entryCount(event.transactionId())).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before.subtract(new BigDecimal("10.00")));
    }

    @Test
    void republishedEventWithNewEventIdIsStillAppliedOnce() {
        // Dedup is by transactionId (the business identity), so even a re-emitted event with a NEW
        // eventId and publishedAt cannot double-apply.
        String account = "acct-1004";
        BigDecimal before = support.balance(account);
        TransactionCreatedEvent first = support.givenTransaction(account, TransactionType.CREDIT, "5.00");
        TransactionCreatedEvent reemitted = new TransactionCreatedEvent(java.util.UUID.randomUUID().toString(),
                first.eventType(), first.schemaVersion(), first.transactionId(), first.accountId(), first.type(),
                first.amount(), first.currency(), first.merchant(), first.occurredAt(), java.time.Instant.now());
        double duplicatesBefore = outcomeCount("duplicate");

        support.publish(first);
        support.publish(reemitted);

        await().atMost(TIMEOUT).until(() -> outcomeCount("duplicate") - duplicatesBefore >= 1);
        assertThat(support.entryCount(first.transactionId())).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(new BigDecimal("5.00")));
    }

    @Test
    void debitBeyondBalanceIsRejectedAsBusinessOutcomeAndRedeliveryChangesNothing() {
        String account = "acct-1005";
        BigDecimal before = support.balance(account); // 5000.00 seeded
        TransactionCreatedEvent tooBig = support.givenTransaction(account, TransactionType.DEBIT,
                before.add(BigDecimal.ONE).toPlainString());

        support.publish(tooBig);
        await().atMost(TIMEOUT).until(() -> "REJECTED".equals(support.status(tooBig.transactionId())));

        support.publish(tooBig); // redelivery
        // Anything published after it on the same key (same partition) is processed after it.
        TransactionCreatedEvent marker = support.givenTransaction(account, TransactionType.CREDIT, "1.00");
        support.publish(marker);
        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(marker.transactionId())));

        assertThat(support.entryCount(tooBig.transactionId())).isZero();
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(BigDecimal.ONE));
        String reason = jdbc.sql("SELECT status_reason FROM transactions WHERE transaction_id = :id")
                .param("id", tooBig.transactionId()).query(String.class).single();
        assertThat(reason).isEqualTo("Insufficient funds");
    }

    @Test
    void manyAccountsAreProcessedInParallelPartitionsWithPerAccountOrderPreserved() {
        int accounts = 20;
        int eventsPerAccount = 10;
        Map<String, List<String>> sentOrder = new HashMap<>();
        Map<String, BigDecimal> expected = new HashMap<>();

        // Interleave accounts: a1e1, a2e1, ..., a1e2, a2e2, ...
        for (int a = 0; a < accounts; a++) {
            String account = "acct-" + (1100 + a);
            expected.put(account, support.balance(account));
            sentOrder.put(account, new ArrayList<>());
        }
        List<TransactionCreatedEvent> all = new ArrayList<>();
        for (int i = 0; i < eventsPerAccount; i++) {
            for (int a = 0; a < accounts; a++) {
                String account = "acct-" + (1100 + a);
                TransactionType type = i % 2 == 0 ? TransactionType.CREDIT : TransactionType.DEBIT;
                String amount = (i + 1) + ".25";
                TransactionCreatedEvent e = support.givenTransaction(account, type, amount);
                all.add(e);
                sentOrder.get(account).add(e.transactionId());
                BigDecimal amt = new BigDecimal(amount);
                expected.merge(account, type == TransactionType.CREDIT ? amt : amt.negate(), BigDecimal::add);
            }
        }
        all.forEach(support::publish);

        await().atMost(Duration.ofSeconds(60)).until(() -> all.stream()
                .allMatch(e -> "PROCESSED".equals(support.status(e.transactionId()))));

        for (var account : sentOrder.keySet()) {
            assertThat(support.balance(account)).as(account).isEqualByComparingTo(expected.get(account));
            // ledger_entry_id grows with insert order, so this is the order the ledger applied them in.
            List<String> appliedOrder = jdbc.sql("""
                            SELECT transaction_id FROM ledger_entries WHERE account_id = :a
                             AND transaction_id = ANY(:ids) ORDER BY ledger_entry_id
                            """)
                    .param("a", account)
                    .param("ids", sentOrder.get(account).toArray(String[]::new))
                    .query(String.class).list();
            assertThat(appliedOrder).as("per-account order for " + account).isEqualTo(sentOrder.get(account));
        }

        Integer partitionsUsed = jdbc.sql("""
                        SELECT count(DISTINCT kafka_partition) FROM ledger_entries
                         WHERE account_id BETWEEN 'acct-1100' AND 'acct-1119'
                        """).query(Integer.class).single();
        assertThat(partitionsUsed).as("work spread across partitions").isGreaterThan(1);
    }

    @Test
    void eventWithUnknownExtraFieldsIsStillProcessed() {
        String account = "acct-1006";
        TransactionCreatedEvent e = support.givenTransaction(account, TransactionType.CREDIT, "3.00");
        String json = """
                {"eventId":"%s","eventType":"TransactionCreated","schemaVersion":1,"transactionId":"%s",
                 "accountId":"%s","type":"CREDIT","amount":3.00,"currency":"CAD","merchant":"M",
                 "occurredAt":"2026-12-10T15:00:00Z","publishedAt":"2026-12-10T15:00:01Z",
                 "someFutureOptionalField":"ignored by tolerant reader"}
                """.formatted(e.eventId(), e.transactionId(), account);

        support.publishRaw(account, json);

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(e.transactionId())));
    }

    @Test
    void eventContradictingStoredTransactionIsNeverApplied() {
        String account = "acct-1007";
        BigDecimal before = support.balance(account);
        TransactionCreatedEvent stored = support.givenTransaction(account, TransactionType.DEBIT, "10.00");
        // The event claims 9999.00, but the source-of-truth row says 10.00.
        TransactionCreatedEvent tampered = new TransactionCreatedEvent(stored.eventId(), stored.eventType(),
                stored.schemaVersion(), stored.transactionId(), account, stored.type(), new BigDecimal("9999.00"),
                "CAD", stored.merchant(), stored.occurredAt(), stored.publishedAt());

        support.publish(tampered);
        // PERMANENT failure: dead-lettered immediately, without retries. A later event on the same
        // partition proves the poison record did not block the partition.
        TransactionCreatedEvent marker = support.givenTransaction(account, TransactionType.CREDIT, "1.00");
        support.publish(marker);
        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(marker.transactionId())));

        assertThat(support.entryCount(stored.transactionId())).isZero();
        assertThat(support.status(stored.transactionId())).isEqualTo("PROCESSING_FAILED");
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(BigDecimal.ONE));
    }

    /**
     * A REAL PostgreSQL lock timeout, with no mocks. Another session holds the account row for 3s,
     * and the ledger runs with lock_timeout = 2s (application.yml). The first attempt fails with
     * SQLSTATE 55P03, which is classified TRANSIENT and retried, and the retry succeeds.
     * Regression test for a bug where Spring delivered this as UncategorizedSQLException and it was
     * dead-lettered as PERMANENT.
     */
    @Test
    void realLockTimeoutIsRetriedAsTransientAndThenSucceeds() throws Exception {
        String account = "acct-1008";
        BigDecimal before = support.balance(account);
        double retriesBefore = meters.get("consumer.retries").counter().count();
        double dltBefore = meters.get("consumer.dead.letters").tag("classification", "transient").counter().count()
                + meters.get("consumer.dead.letters").tag("classification", "permanent").counter().count();

        var locked = new java.util.concurrent.CountDownLatch(1);
        Thread stuckSession = new Thread(() -> tx.executeWithoutResult(status -> {
            jdbc.sql("SELECT 1 FROM accounts WHERE account_id = :a FOR NO KEY UPDATE").param("a", account)
                    .query().listOfRows();
            locked.countDown();
            try {
                Thread.sleep(3_000); // hold the row lock longer than the ledger's 2s lock_timeout
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        stuckSession.start();
        locked.await();

        // Inserting the transaction (FK to accounts → FOR KEY SHARE) is NOT blocked by FOR NO KEY UPDATE.
        // Under the old FOR UPDATE this insert would have waited and failed after 2s.
        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.CREDIT, "9.00");
        support.publish(event);

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(event.transactionId())));
        stuckSession.join();

        assertThat(meters.get("consumer.retries").counter().count() - retriesBefore).isGreaterThanOrEqualTo(1);
        assertThat(meters.get("consumer.dead.letters").tag("classification", "transient").counter().count()
                + meters.get("consumer.dead.letters").tag("classification", "permanent").counter().count())
                .as("nothing dead-lettered").isEqualTo(dltBefore);
        assertThat(support.entryCount(event.transactionId())).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(new BigDecimal("9.00")));
    }
}
