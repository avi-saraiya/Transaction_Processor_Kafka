package com.example.ftp.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;

/**
 * A database failure in the middle of applying an event must:
 *  1. roll back everything already done in that DB transaction (entry insert, balance update),
 *  2. leave the Kafka offset un-acknowledged, so the event is redelivered,
 *  3. apply the event exactly once when the redelivery succeeds.
 *
 * <p>Lives in its own class because the spy bean gives it a separate Spring context.
 */
@LedgerIntegrationTest
class LedgerFailureIntegrationTest {

    @MockitoSpyBean LedgerRepository repository;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired io.micrometer.core.instrument.MeterRegistry meters;

    @Test
    void dbFailureAfterBalanceUpdateRollsBackAndEventIsRedeliveredAndAppliedOnce() throws Exception {
        LedgerTestSupport support = new LedgerTestSupport(jdbc, kafka);
        String account = "acct-1200";
        BigDecimal before = support.balance(account);
        double retriesBefore = meters.get("consumer.retries").counter().count();
        double dltBefore = meters.get("consumer.dead.letters").tag("classification", "transient").counter().count();
        TransactionCreatedEvent event = support.givenTransaction(account, TransactionType.CREDIT, "77.00");

        // Fail at the LAST step of the DB transaction, after the entry insert and the balance update,
        // twice. The third attempt succeeds.
        doThrow(new DataAccessResourceFailureException("simulated DB outage"))
                .doThrow(new DataAccessResourceFailureException("simulated DB outage"))
                .doCallRealMethod()
                .when(repository).markTransaction(eq(event.transactionId()), eq("PROCESSED"), any());

        var sendResult = kafka.send(com.example.ftp.events.Topics.TRANSACTIONS_CREATED, account,
                tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(event)).join();

        await().atMost(Duration.ofSeconds(30))
                .until(() -> "PROCESSED".equals(support.status(event.transactionId())));

        // Transient failure: retried twice (counted), succeeded on attempt 3, never dead-lettered.
        assertThat(meters.get("consumer.retries").counter().count() - retriesBefore).isEqualTo(2);
        assertThat(meters.get("consumer.dead.letters").tag("classification", "transient").counter().count())
                .isEqualTo(dltBefore);
        verify(repository, atLeast(3)).markTransaction(eq(event.transactionId()), eq("PROCESSED"), any());
        assertThat(support.entryCount(event.transactionId())).isEqualTo(1);
        // Two failed attempts, both rolled back: the balance moved exactly once.
        assertThat(support.balance(account)).isEqualByComparingTo(before.add(new BigDecimal("77.00")));

        // The offset is committed only after success: the group's committed position passes the record.
        assertOffsetEventuallyCommittedPast(sendResult);
    }

    private void assertOffsetEventuallyCommittedPast(SendResult<String, String> sent) throws Exception {
        TopicPartition tp = new TopicPartition(sent.getRecordMetadata().topic(), sent.getRecordMetadata().partition());
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()))) {
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                Map<TopicPartition, OffsetAndMetadata> committed = admin
                        .listConsumerGroupOffsets("ledger-service").partitionsToOffsetAndMetadata().get();
                OffsetAndMetadata om = committed.get(tp);
                return om != null && om.offset() > sent.getRecordMetadata().offset();
            });
        }
        // The stubbed failure only applies to this transaction. Reset so other code paths are real.
        doCallRealMethod().when(repository).markTransaction(any(), any(), any());
    }
}
