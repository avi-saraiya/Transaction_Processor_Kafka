package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;

import com.example.ftp.consumer.DltHeaders;
import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Retry exhaustion, permanent failures, poison messages and replay, end to end through Kafka.
 * The test retry policy is 3 retries at 50ms to 200ms (see {@link LedgerIntegrationTest}).
 */
@LedgerIntegrationTest
class DeadLetterIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @MockitoSpyBean LedgerRepository repository;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired MeterRegistry meters;

    LedgerTestSupport support;

    @BeforeEach
    void setUp() {
        support = new LedgerTestSupport(jdbc, kafka);
    }

    private double count(String name, String classification) {
        return meters.get(name).tag("classification", classification).counter().count();
    }

    private double retries() {
        return meters.get("consumer.retries").counter().count();
    }

    private List<ConsumerRecord<String, String>> readDlt(Predicate<ConsumerRecord<String, String>> filter) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of(Topics.TRANSACTIONS_CREATED_DLT));
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(r -> {
                    if (filter.test(r)) {
                        found.add(r);
                    }
                });
            }
        }
        return found;
    }

    private static String header(ConsumerRecord<?, ?> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static long longHeader(ConsumerRecord<?, ?> r, String name) {
        return java.nio.ByteBuffer.wrap(r.headers().lastHeader(name).value()).getLong();
    }

    @Test
    void transientFailureThatNeverClearsIsRetriedThenDeadLetteredAndCanBeReplayedAfterTheFix() {
        String account = "acct-1300";
        BigDecimal before = support.balance(account);
        double retriesBefore = retries();
        double transientDltBefore = count("consumer.dead.letters", "transient");
        // The database "is down" for this account, on every attempt.
        doThrow(new DataAccessResourceFailureException("simulated persistent DB outage"))
                .when(repository).lockAccount(eq(account));

        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.CREDIT, "40.00");
        support.publish(event);

        // --- 1. bounded retries, then the DLT ---
        await().atMost(TIMEOUT).until(() -> "PROCESSING_FAILED".equals(support.status(event.transactionId())));
        assertThat(retries() - retriesBefore).as("retries before giving up").isEqualTo(3);
        assertThat(count("consumer.dead.letters", "transient") - transientDltBefore).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before);

        // --- 2. the DLT record keeps the original payload and carries diagnostics ---
        ConsumerRecord<String, String> dlt = readDlt(r -> r.value().contains(event.transactionId())).getFirst();
        assertThat(dlt.key()).isEqualTo(account);
        assertThat(dlt.value()).contains(event.eventId()); // original payload, unchanged
        assertThat(header(dlt, DltHeaders.CLASSIFICATION)).isEqualTo("TRANSIENT");
        assertThat(header(dlt, DltHeaders.FAILED_AT)).isNotBlank();
        assertThat(header(dlt, KafkaHeaders.DLT_EXCEPTION_FQCN)).isNotBlank();
        assertThat(header(dlt, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN))
                .isEqualTo(DataAccessResourceFailureException.class.getName());
        assertThat(header(dlt, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(Topics.TRANSACTIONS_CREATED);
        assertThat(header(dlt, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP)).isEqualTo("ledger-service");
        assertThat(longHeader(dlt, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isNotNegative();
        assertThat(header(dlt, DltHeaders.ORIGINAL_OFFSET))
                .isEqualTo(Long.toString(longHeader(dlt, KafkaHeaders.DLT_ORIGINAL_OFFSET)));
        assertThat(header(dlt, DltHeaders.ORIGINAL_PARTITION)).isEqualTo(Integer.toString(dlt.partition()));

        // --- 3. the operator fixes the cause, then replays (what scripts/replay-dlt.sh does) ---
        doCallRealMethod().when(repository).lockAccount(eq(account));
        kafka.send(Topics.TRANSACTIONS_CREATED, dlt.key(), dlt.value()).join();

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(event.transactionId())));
        assertThat(support.entryCount(event.transactionId())).isEqualTo(1);
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(new BigDecimal("40.00")));
    }

    @Test
    void malformedMessageIsDeadLetteredImmediatelyWithoutRetriesAndDoesNotBlockThePartition() {
        String account = "acct-1301";
        double retriesBefore = retries();
        double permanentDltBefore = count("consumer.dead.letters", "permanent");
        String marker = "poison-" + UUID.randomUUID();

        support.publishRaw(account, "{ this is not json " + marker);
        // A valid event on the SAME key, so the same partition, published right after the poison record.
        TransactionCreatedEvent next = support.givenTransaction(account, TransactionType.CREDIT, "1.00");
        support.publish(next);

        await().atMost(TIMEOUT).until(() -> "PROCESSED".equals(support.status(next.transactionId())));
        ConsumerRecord<String, String> dlt = readDlt(r -> r.value().contains(marker)).getFirst();

        assertThat(header(dlt, DltHeaders.CLASSIFICATION)).isEqualTo("PERMANENT");
        assertThat(header(dlt, DltHeaders.ERROR)).startsWith("StreamReadException:");
        assertThat(retries() - retriesBefore).as("permanent failures are not retried").isZero();
        assertThat(count("consumer.dead.letters", "permanent") - permanentDltBefore).isEqualTo(1);
    }

    @Test
    void eventForUnknownTransactionIsPermanentAndDoesNotCreateAnything() {
        String account = "acct-1302";
        BigDecimal before = support.balance(account);
        // Event with no source-of-truth row: a "ghost" event.
        var ghost = new TransactionCreatedEvent(UUID.randomUUID().toString(), "TransactionCreated", 1,
                "txn-ghost-" + UUID.randomUUID(), account, TransactionType.CREDIT, new BigDecimal("999.00"), "CAD",
                "Ghost", java.time.Instant.now(), java.time.Instant.now());
        support.publish(ghost);

        ConsumerRecord<String, String> dlt = readDlt(r -> r.value().contains(ghost.transactionId())).getFirst();
        assertThat(header(dlt, DltHeaders.CLASSIFICATION)).isEqualTo("PERMANENT");
        assertThat(header(dlt, DltHeaders.ERROR)).startsWith("InvalidEventException: Unknown transaction");
        assertThat(support.balance(account)).isEqualByComparingTo(before);
    }
}
