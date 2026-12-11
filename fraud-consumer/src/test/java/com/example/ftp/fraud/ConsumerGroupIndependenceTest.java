package com.example.ftp.fraud;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import com.example.ftp.ledger.LedgerApplication;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Runs the REAL ledger application and the REAL fraud application side by side against the same
 * Kafka topic and database, and shows that consumer groups are independent:
 * <ol>
 *   <li>one published event is processed by BOTH groups, each with its own committed offset;</li>
 *   <li>with fraud stopped, the ledger keeps processing, and fraud catches up when restarted.</li>
 * </ol>
 * A distinct property gives this class its own containers, so the topic starts empty.
 */
@FraudIntegrationTest
@TestPropertySource(properties = "test.isolation=consumer-group-independence")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ConsumerGroupIndependenceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(45);

    @Autowired PostgreSQLContainer postgres;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaListenerEndpointRegistry fraudListeners;

    private ConfigurableApplicationContext ledgerApp;
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    void startLedgerApplication() {
        // Command-line arguments have the highest precedence. They are needed because both apps'
        // application.yml files are on this test classpath and the first one found (fraud's) would
        // otherwise also configure the ledger, including group-id "fraud-service".
        ledgerApp = new SpringApplicationBuilder(LedgerApplication.class).run(
                "--spring.application.name=ledger-consumer",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.flyway.enabled=false",
                "--spring.kafka.bootstrap-servers=" + kafkaContainer.getBootstrapServers(),
                "--spring.kafka.consumer.group-id=ledger-service",
                "--server.port=0");
    }

    @AfterAll
    void stopLedgerApplication() {
        if (ledgerApp != null) {
            ledgerApp.close();
        }
    }

    /** Inserts the source-of-truth row (the ledger checks events against it) and publishes the event. */
    private TransactionCreatedEvent publishTransaction(String account, String amount) {
        String txn = "txn-" + UUID.randomUUID().toString().substring(0, 12);
        jdbc.sql("""
                        INSERT INTO transactions (transaction_id, idempotency_key, request_hash, account_id, type,
                                                  amount, currency, occurred_at, status)
                        VALUES (:id, :key, repeat('a', 64), :account, 'CREDIT', :amount, 'CAD', now(), 'PENDING_PROCESSING')
                        """)
                .param("id", txn).param("key", "key-" + txn).param("account", account)
                .param("amount", new BigDecimal(amount)).update();
        var e = new TransactionCreatedEvent(UUID.randomUUID().toString(), "TransactionCreated", 1, txn, account,
                TransactionType.CREDIT, new BigDecimal(amount), "CAD", "Shop", Instant.now(), Instant.now());
        kafka.send(Topics.TRANSACTIONS_CREATED, account, json.writeValueAsString(e)).join();
        return e;
    }

    private boolean ledgerProcessed(String txn) {
        return "PROCESSED".equals(jdbc.sql("SELECT status FROM transactions WHERE transaction_id = :id")
                .param("id", txn).query(String.class).single());
    }

    private boolean fraudEvaluated(String txn) {
        return jdbc.sql("SELECT count(*) FROM fraud_results WHERE transaction_id = :id")
                .param("id", txn).query(Integer.class).single() == 1;
    }

    private long committedOffsetsSum(AdminClient admin, String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets =
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
        return offsets.values().stream().mapToLong(OffsetAndMetadata::offset).sum();
    }

    @Test
    @Order(1)
    void bothGroupsReceiveAndProcessTheSameEventWithTheirOwnOffsets() throws Exception {
        TransactionCreatedEvent e = publishTransaction("acct-2700", "15.00");

        await().atMost(TIMEOUT).until(() -> ledgerProcessed(e.transactionId()) && fraudEvaluated(e.transactionId()));

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers()))) {
            // Each group has its own committed position on the topic. Both moved past the event.
            await().atMost(TIMEOUT).until(() -> committedOffsetsSum(admin, "ledger-service") >= 1
                    && committedOffsetsSum(admin, "fraud-service") >= 1);
        }
    }

    @Test
    @Order(2)
    void ledgerKeepsWorkingWhileFraudIsStoppedAndFraudCatchesUpAfterRestart() {
        fraudListeners.stop(); // the fraud service is "down"
        try {
            TransactionCreatedEvent e = publishTransaction("acct-2701", "25.00");

            await().atMost(TIMEOUT).until(() -> ledgerProcessed(e.transactionId()));
            assertThat(fraudEvaluated(e.transactionId())).as("fraud is stopped").isFalse();

            fraudListeners.start(); // fraud comes back and resumes from its committed offset
            await().atMost(TIMEOUT).until(() -> fraudEvaluated(e.transactionId()));
        } finally {
            if (!fraudListeners.isRunning()) {
                fraudListeners.start();
            }
        }
    }
}
