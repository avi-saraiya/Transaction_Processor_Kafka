package com.example.ftp.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * End-to-end: the REAL api-service, ledger-consumer and fraud-consumer executable jars run as
 * separate processes against real PostgreSQL and Kafka (Testcontainers). The tests touch the system
 * only from the outside: HTTP, SQL reads and the Kafka topic.
 *
 * <pre>
 *  HTTP ─► api-service ─► Postgres (transaction + outbox) ─► publisher ─► Kafka ─┬─► ledger-consumer ─► ledger/balance
 *                                                                              └─► fraud-consumer  ─► fraud_results
 * </pre>
 * Each test uses its own synthetic accounts, so tests don't interfere.
 * Recovery tests run last and always leave every service running again.
 */
@Tag("e2e")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TransactionFlowE2ETest {

    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final BigDecimal OPENING = new BigDecimal("5000.00");
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17.12-alpine");
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.2.2");
    static AppProcess api;
    static AppProcess ledger;
    static AppProcess fraud;

    @BeforeAll
    static void startSystem() throws Exception {
        postgres.start();
        kafka.start();
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic("transactions.created", 3, (short) 1),
                    new NewTopic("transactions.created.DLT", 3, (short) 1))).all().get();
        }
        List<String> common = List.of(
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers());

        List<String> apiArgs = new ArrayList<>(common);
        apiArgs.addAll(List.of(
                "--outbox.publisher.poll-interval-ms=100",
                // Short timeouts and lease, so the outage and crash scenarios recover within the test timeout.
                "--outbox.publisher.lease=PT15S",
                "--outbox.publisher.send-timeout=PT8S",
                "--spring.kafka.producer.properties[delivery.timeout.ms]=5000",
                "--spring.kafka.producer.properties[request.timeout.ms]=3000",
                "--spring.kafka.producer.properties[max.block.ms]=3000"));
        List<String> consumerArgs = new ArrayList<>(common);
        consumerArgs.addAll(List.of(
                // After a SIGKILL, the broker reassigns partitions once the session times out (default 45s).
                "--spring.kafka.consumer.properties[session.timeout.ms]=10000",
                "--consumer.retry.initial-interval=100ms"));

        // api-service first: its Flyway migrations create the schema the consumers rely on.
        api = new AppProcess("api-service", "e2e.jar.api", apiArgs).start();
        ledger = new AppProcess("ledger-consumer", "e2e.jar.ledger", consumerArgs).start();
        fraud = new AppProcess("fraud-consumer", "e2e.jar.fraud", consumerArgs).start();
    }

    @AfterAll
    static void stopSystem() {
        for (AppProcess p : new AppProcess[] {fraud, ledger, api}) {
            if (p != null) {
                p.stop();
            }
        }
        kafka.stop();
        postgres.stop();
    }

    // ------------------------------------------------------------------------------- helpers

    private static String newId(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 12);
    }

    private static String body(String txn, String key, String account, String type, String amount) {
        return """
                {"transactionId":"%s","idempotencyKey":"%s","accountId":"%s","type":"%s","amount":%s,
                 "currency":"CAD","merchant":"E2E Merchant","occurredAt":"2026-12-11T15:00:00Z"}
                """.formatted(txn, key, account, type, amount);
    }

    private static HttpResponse<String> post(String json) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(api.baseUrl() + "/api/v1/transactions"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(json)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode get(String txn) throws Exception {
        HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(api.baseUrl() + "/api/v1/transactions/" + txn))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        return JSON.readTree(r.body());
    }

    private static String apiStatus(String txn) {
        try {
            return get(txn).get("status").asString();
        } catch (Exception e) {
            return "UNAVAILABLE";
        }
    }

    private static void awaitStatus(String txn, String status) {
        await("transaction %s reaches %s".formatted(txn, status)).atMost(TIMEOUT)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> status.equals(apiStatus(txn)));
    }

    private static Object sqlValue(String sql, Object... params) throws SQLException {
        try (Connection c = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword()); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        }
    }

    private static long count(String table, String column, String txn) throws SQLException {
        return ((Number) sqlValue("SELECT count(*) FROM " + table + " WHERE " + column + " = ?", txn)).longValue();
    }

    private static BigDecimal balance(String account) throws SQLException {
        return (BigDecimal) sqlValue("SELECT balance FROM accounts WHERE account_id = ?", account);
    }

    // ------------------------------------------------------------------------------- scenarios

    @Test
    @Order(1)
    void oneTransactionFlowsThroughTheWholeSystem() throws Exception {
        String account = "acct-1500";
        String txn = newId("e2e");

        // 1. API accepts it. "Accepted" is not "processed".
        HttpResponse<String> response = post(body(txn, newId("key"), account, "DEBIT", "42.75"));
        assertThat(response.statusCode()).isEqualTo(201);
        assertThat(JSON.readTree(response.body()).get("status").asString()).isEqualTo("ACCEPTED");

        // 2. Stored in PostgreSQL, together with its outbox event.
        assertThat(count("transactions", "transaction_id", txn)).isEqualTo(1);
        assertThat(count("outbox_events", "aggregate_id", txn)).isEqualTo(1);

        // 3. Eventually processed by the ledger, and the status says so.
        awaitStatus(txn, "PROCESSED");

        // 4. The outbox row was marked published, and the event is on Kafka keyed by accountId.
        assertThat(sqlValue("SELECT published_at FROM outbox_events WHERE aggregate_id = ?", txn)).isNotNull();
        assertThat(readTopicFor(txn)).singleElement().satisfies(r -> assertThat(r.key()).isEqualTo(account));

        // 5. Exactly one ledger entry, and the correct balance.
        assertThat(count("ledger_entries", "transaction_id", txn)).isEqualTo(1);
        assertThat(balance(account)).isEqualByComparingTo(OPENING.subtract(new BigDecimal("42.75")));

        // 6. The fraud service evaluated it independently.
        await().atMost(TIMEOUT).until(() -> count("fraud_results", "transaction_id", txn) == 1);
        assertThat(sqlValue("SELECT decision FROM fraud_results WHERE transaction_id = ?", txn)).isEqualTo("LOW_RISK");
    }

    @Test
    @Order(2)
    void clientRetryOfTheSameRequestHasExactlyOneEffectEverywhere() throws Exception {
        String account = "acct-1501";
        String txn = newId("e2e");
        String json = body(txn, newId("key"), account, "CREDIT", "100.00");

        assertThat(post(json).statusCode()).isEqualTo(201);
        assertThat(post(json).statusCode()).isEqualTo(200); // idempotent replay
        awaitStatus(txn, "PROCESSED");
        await().atMost(TIMEOUT).until(() -> count("fraud_results", "transaction_id", txn) == 1);

        assertThat(count("transactions", "transaction_id", txn)).isEqualTo(1);
        assertThat(count("outbox_events", "aggregate_id", txn)).isEqualTo(1);
        assertThat(count("ledger_entries", "transaction_id", txn)).isEqualTo(1);
        assertThat(balance(account)).isEqualByComparingTo(OPENING.add(new BigDecimal("100.00")));
    }

    @Test
    @Order(3)
    void overdraftIsRejectedByTheLedgerButStillScoredByFraud() throws Exception {
        String account = "acct-1502";
        String txn = newId("e2e");

        assertThat(post(body(txn, newId("key"), account, "DEBIT", "6000.00")).statusCode()).isEqualTo(201);

        awaitStatus(txn, "REJECTED");
        assertThat(get(txn).get("statusReason").asString()).isEqualTo("Insufficient funds");
        assertThat(count("ledger_entries", "transaction_id", txn)).isZero();
        assertThat(balance(account)).isEqualByComparingTo(OPENING);
        await().atMost(TIMEOUT).until(() -> count("fraud_results", "transaction_id", txn) == 1);
        assertThat(sqlValue("SELECT reason FROM fraud_results WHERE transaction_id = ?", txn).toString())
                .contains("LARGE_AMOUNT");
    }

    @Test
    @Order(4)
    void kafkaOutageDoesNotStopTheApiAndEverythingCatchesUp() throws Exception {
        String account = "acct-1503";
        List<String> txns = List.of(newId("e2e"), newId("e2e"), newId("e2e"));

        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            for (String txn : txns) {
                assertThat(post(body(txn, newId("key"), account, "CREDIT", "10.00")).statusCode()).isEqualTo(201);
            }
            for (String txn : txns) {
                assertThat(apiStatus(txn)).isEqualTo("ACCEPTED"); // stored, not yet published
            }
            // Keep Kafka down until the publisher has actually FAILED and scheduled a retry, so the test
            // exercises failure, backoff and retry, not just a send that waits out a short pause.
            await("outbox records a failed publish attempt").atMost(TIMEOUT).until(() ->
                    sqlValue("SELECT last_error FROM outbox_events WHERE aggregate_id = ?", txns.getFirst()) != null);
            assertThat(sqlValue("SELECT published_at FROM outbox_events WHERE aggregate_id = ?", txns.getFirst()))
                    .isNull();
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        for (String txn : txns) {
            awaitStatus(txn, "PROCESSED");
            assertThat(count("ledger_entries", "transaction_id", txn)).isEqualTo(1);
        }
        assertThat(balance(account)).isEqualByComparingTo(OPENING.add(new BigDecimal("30.00")));
    }

    @Test
    @Order(5)
    void ledgerCrashLosesNothingAndDuplicatesNothing() throws Exception {
        List<String> accounts = List.of("acct-1504", "acct-1505", "acct-1506", "acct-1507", "acct-1508");
        List<String> txns = new ArrayList<>();

        ledger.kill(); // SIGKILL: no graceful shutdown, no offset commit, no "leave group"
        try {
            for (String account : accounts) {
                String txn = newId("e2e");
                txns.add(txn);
                assertThat(post(body(txn, newId("key"), account, "DEBIT", "25.00")).statusCode()).isEqualTo(201);
            }
            // Published and evaluated by fraud (independent group), but NOT applied: the ledger is down.
            for (String txn : txns) {
                awaitStatus(txn, "PENDING_PROCESSING");
                await().atMost(TIMEOUT).until(() -> count("fraud_results", "transaction_id", txn) == 1);
                assertThat(count("ledger_entries", "transaction_id", txn)).isZero();
            }
        } finally {
            ledger.start(); // resumes from the group's last committed offsets
        }

        for (int i = 0; i < txns.size(); i++) {
            awaitStatus(txns.get(i), "PROCESSED");
            assertThat(count("ledger_entries", "transaction_id", txns.get(i))).isEqualTo(1);
            assertThat(balance(accounts.get(i))).isEqualByComparingTo(OPENING.subtract(new BigDecimal("25.00")));
        }
    }

    @Test
    @Order(6)
    void apiCrashWithUnpublishedOutboxRowsIsRecoveredByTheNextInstance() throws Exception {
        String account = "acct-1509";
        String txn = newId("e2e");

        // Kafka down, so the event stays in the outbox. Then the API itself crashes.
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            assertThat(post(body(txn, newId("key"), account, "CREDIT", "7.00")).statusCode()).isEqualTo(201);
            assertThat(sqlValue("SELECT published_at FROM outbox_events WHERE aggregate_id = ?", txn)).isNull();
            api.kill();
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        // A new API instance finds the unpublished row (after any lease of the dead instance expires).
        api.start();
        awaitStatus(txn, "PROCESSED");
        assertThat(count("ledger_entries", "transaction_id", txn)).isEqualTo(1);
        assertThat(balance(account)).isEqualByComparingTo(OPENING.add(new BigDecimal("7.00")));
    }

    // ------------------------------------------------------------------------------- Kafka helper

    private static List<ConsumerRecord<String, String>> readTopicFor(String txn) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "e2e-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of("transactions.created"));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(r -> {
                    if (r.value().contains(txn)) {
                        found.add(r);
                    }
                });
            }
        }
        return found;
    }
}
