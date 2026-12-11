package com.example.ftp.fraud;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

/** fraud-service consuming real Kafka events and writing fraud_results. Each test uses its own account IDs. */
@FraudIntegrationTest
class FraudConsumerIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Instant T0 = Instant.parse("2026-12-10T15:00:00Z");

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JdbcClient jdbc;
    @Autowired MeterRegistry meters;
    @Autowired org.testcontainers.kafka.KafkaContainer kafkaContainer;
    private final JsonMapper json = JsonMapper.builder().build();

    private TransactionCreatedEvent publish(String account, String amount, Instant occurredAt) {
        var e = new TransactionCreatedEvent(UUID.randomUUID().toString(), "TransactionCreated", 1,
                "txn-" + UUID.randomUUID().toString().substring(0, 12), account, TransactionType.DEBIT,
                new BigDecimal(amount), "CAD", "Shop", occurredAt, Instant.now());
        publish(e);
        return e;
    }

    private void publish(TransactionCreatedEvent e) {
        kafka.send(Topics.TRANSACTIONS_CREATED, e.accountId(), json.writeValueAsString(e)).join();
    }

    private Map<String, Object> awaitResult(String transactionId) {
        await().atMost(TIMEOUT).until(() -> count(transactionId) == 1);
        return jdbc.sql("SELECT * FROM fraud_results WHERE transaction_id = :id").param("id", transactionId)
                .query().singleRow();
    }

    private int count(String transactionId) {
        return jdbc.sql("SELECT count(*) FROM fraud_results WHERE transaction_id = :id")
                .param("id", transactionId).query(Integer.class).single();
    }

    @Test
    void ordinaryTransactionIsStoredAsLowRisk() {
        var e = publish("fraud-acct-1", "42.75", T0);
        Map<String, Object> r = awaitResult(e.transactionId());
        assertThat(r.get("decision")).isEqualTo("LOW_RISK");
        assertThat(r.get("risk_score")).isEqualTo(0);
        assertThat(r.get("reason")).isEqualTo("No rules triggered");
    }

    @Test
    void largeAmountIsFlaggedForReviewWithReason() {
        var e = publish("fraud-acct-2", "2500.00", T0);
        Map<String, Object> r = awaitResult(e.transactionId());
        assertThat(r.get("decision")).isEqualTo("REVIEW");
        assertThat((String) r.get("reason")).startsWith("LARGE_AMOUNT");
    }

    @Test
    void sixthTransactionWithinTenMinutesTriggersVelocity() {
        List<TransactionCreatedEvent> events = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            events.add(publish("fraud-acct-3", "10.00", T0.plus(Duration.ofMinutes(i))));
        }
        events.forEach(e -> awaitResult(e.transactionId()));
        assertThat(awaitResult(events.get(4).transactionId()).get("reason")).isEqualTo("No rules triggered");
        assertThat((String) awaitResult(events.get(5).transactionId()).get("reason")).contains("VELOCITY");
    }

    @Test
    void transactionsOutsideTheWindowDoNotCountForVelocity() {
        List<TransactionCreatedEvent> events = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            events.add(publish("fraud-acct-4", "10.00", T0.plus(Duration.ofMinutes(11L * i)))); // 11 minutes apart
        }
        events.forEach(e -> assertThat((String) awaitResult(e.transactionId()).get("reason")).doesNotContain("VELOCITY"));
    }

    @Test
    void largeAndUnusualTransactionIsHighRisk() {
        for (int i = 0; i < 3; i++) {
            awaitResult(publish("fraud-acct-5", "20.00", T0.plus(Duration.ofHours(i))).transactionId());
        }
        var big = publish("fraud-acct-5", "1500.00", T0.plus(Duration.ofHours(5)));
        Map<String, Object> r = awaitResult(big.transactionId());
        assertThat(r.get("decision")).isEqualTo("HIGH_RISK");
        assertThat((String) r.get("reason")).contains("LARGE_AMOUNT").contains("UNUSUAL_SIZE");
    }

    @Test
    void duplicateDeliveriesCreateOneResult() {
        double before = meters.get("fraud.events.duplicate").counter().count();
        var e = publish("fraud-acct-6", "5.00", T0);
        publish(e);
        publish(e);
        await().atMost(TIMEOUT).until(() -> meters.get("fraud.events.duplicate").counter().count() - before >= 2);
        assertThat(count(e.transactionId())).isEqualTo(1);
    }

    @Test
    void malformedEventIsDeadLetteredWithFraudGroupAndConsumerContinues() {
        double before = meters.get("consumer.dead.letters").tag("classification", "permanent").counter().count();
        kafka.send(Topics.TRANSACTIONS_CREATED, "fraud-acct-7", "not-json-at-all").join();
        var next = publish("fraud-acct-7", "1.00", T0);

        awaitResult(next.transactionId()); // the partition was not blocked
        await().atMost(TIMEOUT).until(() ->
                meters.get("consumer.dead.letters").tag("classification", "permanent").counter().count() - before >= 1);

        var dlt = com.example.ftp.fraud.DltReader.readOne(kafkaContainer.getBootstrapServers(),
                r -> "not-json-at-all".equals(r.value()), TIMEOUT);
        assertThat(DltReader.header(dlt, org.springframework.kafka.support.KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP))
                .isEqualTo("fraud-service");
    }
}
