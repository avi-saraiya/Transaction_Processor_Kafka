package com.example.ftp.api.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.example.ftp.api.ApiIntegrationTest;
import com.example.ftp.api.support.TopicReader;
import com.example.ftp.api.transaction.CreateTransactionRequest;
import com.example.ftp.api.transaction.TransactionService;
import com.example.ftp.events.EventHeaders;
import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionType;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Transactional outbox and publisher behaviour against real PostgreSQL and Kafka.
 * The scheduler is disabled (see {@link ApiIntegrationTest}). Each test drives publication by
 * calling {@link OutboxPublisher#publishPending()}.
 */
@ApiIntegrationTest
class OutboxIntegrationTest {

    @Autowired TransactionService service;
    @Autowired OutboxPublisher publisher;
    @Autowired OutboxRepository outboxRepository;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired KafkaContainer kafka;
    @Autowired JsonMapper json;
    @Autowired MeterRegistry meters;

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 12);
    }

    private static CreateTransactionRequest request(String txnId, String accountId) {
        return new CreateTransactionRequest(txnId, "key-" + txnId, accountId, TransactionType.DEBIT,
                new BigDecimal("42.75"), "CAD", "Example Grocery", Instant.parse("2026-12-10T15:00:00Z"));
    }

    private String create(String accountId) {
        String txn = "txn-" + uid();
        service.create(request(txn, accountId));
        return txn;
    }

    private Map<String, Object> outboxRow(String txn) {
        return jdbc.sql("SELECT * FROM outbox_events WHERE aggregate_id = :id").param("id", txn)
                .query().singleRow();
    }

    private String eventIdOf(String txn) {
        return outboxRow(txn).get("event_id").toString();
    }

    private int count(String sql, String txn) {
        return jdbc.sql(sql).param("id", txn).query(Integer.class).single();
    }

    private void publishUntilPublished(String txn) {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).until(() -> {
            publisher.publishPending();
            return outboxRow(txn).get("published_at") != null;
        });
    }

    private List<ConsumerRecord<String, String>> readEvents(Set<String> eventIds, int expectedCount) {
        return TopicReader.read(kafka.getBootstrapServers(), Topics.TRANSACTIONS_CREATED,
                r -> eventIds.contains(TopicReader.header(r, EventHeaders.EVENT_ID)),
                list -> list.size() >= expectedCount, Duration.ofSeconds(30));
    }

    // ------------------------------------------------------------- atomic write

    @Test
    void acceptedTransactionWritesOutboxRowInSameTransaction() {
        String txn = create("acct-2001");

        Map<String, Object> row = outboxRow(txn);
        assertThat(row.get("topic")).isEqualTo(Topics.TRANSACTIONS_CREATED);
        assertThat(row.get("message_key")).isEqualTo("acct-2001");
        assertThat(row.get("event_type")).isEqualTo("TransactionCreated");
        assertThat(row.get("schema_version")).isEqualTo(1);
        assertThat(row.get("published_at")).isNull();
        assertThat(row.get("payload").toString()).contains(txn);
    }

    @Test
    void rollbackRemovesBothTransactionAndOutboxRow() {
        String txn = "txn-" + uid();
        // The service joins the surrounding transaction. A failure after create() rolls back BOTH rows.
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            service.create(request(txn, "acct-2001"));
            throw new IllegalStateException("simulated failure after the inserts");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(count("SELECT count(*) FROM transactions WHERE transaction_id = :id", txn)).isZero();
        assertThat(count("SELECT count(*) FROM outbox_events WHERE aggregate_id = :id", txn)).isZero();
    }

    @Test
    void idempotentReplayDoesNotWriteSecondOutboxRow() {
        String txn = "txn-" + uid();
        service.create(request(txn, "acct-2001"));
        service.create(request(txn, "acct-2001"));
        assertThat(count("SELECT count(*) FROM outbox_events WHERE aggregate_id = :id", txn)).isEqualTo(1);
    }

    // ------------------------------------------------------------- publishing

    @Test
    void publisherSendsKeyedVersionedEventAndMarksRowPublished() {
        String txn = create("acct-2002");
        String eventId = eventIdOf(txn);

        publishUntilPublished(txn);

        List<ConsumerRecord<String, String>> records = readEvents(Set.of(eventId), 1);
        assertThat(records).hasSize(1);
        ConsumerRecord<String, String> record = records.getFirst();
        assertThat(record.key()).isEqualTo("acct-2002");
        assertThat(TopicReader.header(record, EventHeaders.EVENT_TYPE)).isEqualTo("TransactionCreated");
        assertThat(TopicReader.header(record, EventHeaders.SCHEMA_VERSION)).isEqualTo("1");

        JsonNode payload = json.readTree(record.value());
        assertThat(payload.get("eventId").asString()).isEqualTo(eventId);
        assertThat(payload.get("transactionId").asString()).isEqualTo(txn);
        assertThat(payload.get("schemaVersion").asInt()).isEqualTo(1);
        assertThat(payload.get("type").asString()).isEqualTo("DEBIT");
        assertThat(payload.get("amount").decimalValue()).isEqualByComparingTo("42.75");
        assertThat(payload.get("occurredAt").asString()).isEqualTo("2026-12-10T15:00:00Z");
        assertThat(payload.get("publishedAt").isNull()).isFalse();

        String status = jdbc.sql("SELECT status FROM transactions WHERE transaction_id = :id")
                .param("id", txn).query(String.class).single();
        assertThat(status).isEqualTo("PENDING_PROCESSING");
    }

    @Test
    void eventsForTheSameAccountLandOnTheSamePartition() {
        List<String> txns = List.of(create("acct-2003"), create("acct-2003"), create("acct-2003"));
        txns.forEach(this::publishUntilPublished);
        Set<String> ids = txns.stream().map(this::eventIdOf).collect(Collectors.toSet());

        List<ConsumerRecord<String, String>> records = readEvents(ids, 3);
        assertThat(records).hasSize(3);
        assertThat(records.stream().map(ConsumerRecord::partition).distinct()).hasSize(1);
    }

    // ------------------------------------------------------------- failures and recovery

    @Test
    void kafkaOutageKeepsEventAndPublishesAfterRecovery() {
        String containerId = kafka.getContainerId();
        String txn;
        kafka.getDockerClient().pauseContainerCmd(containerId).exec();
        try {
            txn = create("acct-2004");
            OutboxPublisher.CycleResult result = publisher.publishPending();
            assertThat(result.failed()).isPositive();

            Map<String, Object> row = outboxRow(txn);
            assertThat(row.get("published_at")).isNull();     // not lost, not wrongly marked
            assertThat(row.get("attempt_count")).isEqualTo(1);
            assertThat(row.get("last_error")).isNotNull();
            assertThat(row.get("locked_until")).isNull();     // lease released for the retry
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(containerId).exec();
        }

        // After recovery the normal retry loop (with backoff) publishes it.
        publishUntilPublished(txn);

        // At least once, possibly twice. A TIMEOUT is not proof of FAILURE: the paused broker may
        // already hold the first send and append it when unpaused, while our client reported a
        // timeout and retried. (Observed in practice while writing this test.) Every copy carries
        // the same eventId and transactionId, so idempotent consumers apply it once.
        String eventId = eventIdOf(txn);
        List<ConsumerRecord<String, String>> records = readEvents(Set.of(eventId), 1);
        assertThat(records).isNotEmpty().hasSizeLessThanOrEqualTo(2);
        assertThat(records).allSatisfy(r -> {
            assertThat(r.key()).isEqualTo("acct-2004");
            assertThat(json.readTree(r.value()).get("transactionId").asString()).isEqualTo(txn);
        });
    }

    @Test
    void rowLeasedByAnotherInstanceIsSkippedUntilLeaseExpires() {
        String txn = create("acct-2005");
        // Simulate another publisher instance that claimed the row and is still working on it.
        jdbc.sql("UPDATE outbox_events SET locked_until = now() + interval '1 hour', attempt_count = 1 "
                + "WHERE aggregate_id = :id").param("id", txn).update();
        publisher.publishPending();
        assertThat(outboxRow(txn).get("published_at")).isNull();

        // That instance crashed: its lease expires and this instance takes over (restart resume).
        jdbc.sql("UPDATE outbox_events SET locked_until = now() - interval '1 second' "
                + "WHERE aggregate_id = :id").param("id", txn).update();
        publishUntilPublished(txn);
        assertThat(outboxRow(txn).get("attempt_count")).isEqualTo(2);
    }

    @Test
    void concurrentPublishersPublishEachEventExactlyOnce() throws Exception {
        List<String> txns = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            txns.add(create("acct-" + (2100 + i % 10)));
        }
        Set<String> ids = txns.stream().map(this::eventIdOf).collect(Collectors.toSet());

        int instances = 4;
        ExecutorService pool = Executors.newFixedThreadPool(instances);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < instances; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    while (publisher.publishPending().claimed() > 0) {
                        // keep draining
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }

        List<ConsumerRecord<String, String>> records = readEvents(ids, 60);
        Map<String, Long> perEvent = records.stream().collect(Collectors.groupingBy(
                r -> TopicReader.header(r, EventHeaders.EVENT_ID), Collectors.counting()));
        assertThat(perEvent).hasSize(60);
        assertThat(perEvent.values()).allMatch(c -> c == 1L);
    }

    @Test
    void crashBeforeMarkingPublishedCausesDuplicateWithSameEventId() {
        String txn = create("acct-2006");
        String eventId = eventIdOf(txn);
        publishUntilPublished(txn);

        // Simulate the crash window: Kafka acknowledged, but the "published" update never committed.
        jdbc.sql("UPDATE outbox_events SET published_at = NULL WHERE aggregate_id = :id")
                .param("id", txn).update();
        publishUntilPublished(txn);

        List<ConsumerRecord<String, String>> records = readEvents(Set.of(eventId), 2);
        // Two deliveries of the SAME event. This is why consumers must be idempotent.
        assertThat(records).hasSize(2);
        assertThat(records).extracting(ConsumerRecord::key).containsOnly("acct-2006");
        assertThat(records.stream().map(r -> json.readTree(r.value()).get("transactionId").asString()))
                .containsOnly(txn);
    }

    @Test
    void rowIsParkedAfterMaxAttemptsAndNoLongerClaimed() {
        String txn = create("acct-2007");
        UUID eventId = UUID.fromString(eventIdOf(txn));
        // Claim it (attempt 1), then fail with maxAttempts = 1.
        jdbc.sql("UPDATE outbox_events SET attempt_count = 1, locked_until = now() + interval '1 minute' "
                + "WHERE event_id = :id").param("id", eventId).update();
        boolean parked = outboxRepository.markFailed(eventId, "simulated", Duration.ZERO, 1);

        assertThat(parked).isTrue();
        assertThat(outboxRow(txn).get("parked_at")).isNotNull();
        publisher.publishPending();
        assertThat(outboxRow(txn).get("published_at")).isNull();
    }

    @Test
    void pendingGaugeReflectsBacklog() {
        Function<String, Double> gauge = name -> meters.get(name).gauge().value();
        // Drain whatever earlier tests left behind.
        await().atMost(Duration.ofSeconds(60)).until(() -> {
            publisher.publishPending();
            return gauge.apply("outbox.events.pending") == 0.0;
        });

        create("acct-2008");
        create("acct-2008");
        assertThat(gauge.apply("outbox.events.pending")).isEqualTo(2.0);
        assertThat(gauge.apply("outbox.oldest.pending.age.seconds")).isGreaterThanOrEqualTo(0.0);

        await().atMost(Duration.ofSeconds(60)).until(() -> {
            publisher.publishPending();
            return gauge.apply("outbox.events.pending") == 0.0;
        });
    }
}
