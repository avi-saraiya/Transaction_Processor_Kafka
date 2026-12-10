package com.example.ftp.api.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.ftp.api.TestcontainersConfiguration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * End-to-end tests of the HTTP API against a real PostgreSQL (Testcontainers).
 * Every test uses fresh random IDs, so tests are isolated without truncating tables.
 */
@SpringBootTest
@AutoConfigureMockMvc
@Import(TestcontainersConfiguration.class)
class TransactionApiIntegrationTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    JdbcClient jdbc;

    private static String uid() {
        return UUID.randomUUID().toString().substring(0, 12);
    }

    private static String body(String txnId, String key, String accountId, String type, String amount,
            String currency, String occurredAt) {
        return """
                {
                  "transactionId": "%s",
                  "idempotencyKey": "%s",
                  "accountId": "%s",
                  "type": "%s",
                  "amount": %s,
                  "currency": "%s",
                  "merchant": "Example Grocery",
                  "occurredAt": "%s"
                }
                """.formatted(txnId, key, accountId, type, amount, currency, occurredAt);
    }

    private static String validBody(String txnId, String key) {
        return body(txnId, key, "acct-2001", "DEBIT", "42.75", "CAD", "2026-12-10T15:00:00Z");
    }

    private ResultActions postJson(String json) throws Exception {
        return mvc.perform(post("/api/v1/transactions").contentType(MediaType.APPLICATION_JSON).content(json));
    }

    private int countByKey(String key) {
        return jdbc.sql("SELECT count(*) FROM transactions WHERE idempotency_key = :k")
                .param("k", key).query(Integer.class).single();
    }

    // ---------------------------------------------------------------- happy path

    @Test
    void validTransactionIsStoredAndReturned201() throws Exception {
        String txn = "txn-" + uid();
        String key = "key-" + uid();

        postJson(validBody(txn, key))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "/api/v1/transactions/" + txn))
                .andExpect(jsonPath("$.transactionId").value(txn))
                .andExpect(jsonPath("$.status").value("ACCEPTED"))
                .andExpect(jsonPath("$.amount").value(42.75))
                .andExpect(jsonPath("$.idempotencyKey").doesNotExist())
                .andExpect(jsonPath("$.requestHash").doesNotExist())
                // Shown with currency scale (2), even though the DB column is NUMERIC(19,4).
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers.content()
                        .string(org.hamcrest.Matchers.containsString("\"amount\":42.75,")));

        var amount = jdbc.sql("SELECT amount FROM transactions WHERE transaction_id = :id")
                .param("id", txn).query(java.math.BigDecimal.class).single();
        assertThat(amount).isEqualByComparingTo("42.75");
    }

    @Test
    void getReturnsStoredTransaction() throws Exception {
        String txn = "txn-" + uid();
        postJson(validBody(txn, "key-" + uid())).andExpect(status().isCreated());

        mvc.perform(get("/api/v1/transactions/{id}", txn))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.transactionId").value(txn))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));
    }

    @Test
    void getUnknownTransactionReturns404ProblemDetail() throws Exception {
        mvc.perform(get("/api/v1/transactions/{id}", "txn-does-not-exist"))
                .andExpect(status().isNotFound())
                .andExpect(header().string("Content-Type", "application/problem+json"))
                .andExpect(jsonPath("$.status").value(404));
    }

    // ---------------------------------------------------------------- idempotency

    @Test
    void identicalRetryReturnsOriginalWithoutCreatingDuplicate() throws Exception {
        String txn = "txn-" + uid();
        String key = "key-" + uid();
        postJson(validBody(txn, key)).andExpect(status().isCreated());

        postJson(validBody(txn, key))
                .andExpect(status().isOk())
                .andExpect(header().string(TransactionController.REPLAY_HEADER, "true"))
                .andExpect(jsonPath("$.transactionId").value(txn));

        assertThat(countByKey(key)).isEqualTo(1);
    }

    @Test
    void retryWithEquivalentAmountScaleIsStillAReplay() throws Exception {
        String txn = "txn-" + uid();
        String key = "key-" + uid();
        postJson(body(txn, key, "acct-2001", "DEBIT", "42.5", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isCreated());
        postJson(body(txn, key, "acct-2001", "DEBIT", "42.50", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isOk());
    }

    @Test
    void sameKeyWithDifferentContentReturns409() throws Exception {
        String txn = "txn-" + uid();
        String key = "key-" + uid();
        postJson(validBody(txn, key)).andExpect(status().isCreated());

        postJson(body(txn, key, "acct-2001", "DEBIT", "99.99", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409));

        assertThat(countByKey(key)).isEqualTo(1);
    }

    @Test
    void sameTransactionIdWithDifferentKeyReturns409() throws Exception {
        String txn = "txn-" + uid();
        postJson(validBody(txn, "key-" + uid())).andExpect(status().isCreated());

        postJson(validBody(txn, "key-" + uid())).andExpect(status().isConflict());
    }

    @Test
    void concurrentIdenticalRequestsCreateExactlyOneTransaction() throws Exception {
        String txn = "txn-" + uid();
        String key = "key-" + uid();
        String json = validBody(txn, key);
        int threads = 8;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                Callable<Integer> call = () -> {
                    start.await();
                    return postJson(json).andReturn().getResponse().getStatus();
                };
                results.add(pool.submit(call));
            }
            start.countDown();
            List<Integer> statuses = new ArrayList<>();
            for (Future<Integer> f : results) {
                statuses.add(f.get());
            }
            assertThat(statuses).containsOnly(201, 200);
            assertThat(statuses).filteredOn(s -> s == 201).hasSize(1);
        } finally {
            pool.shutdownNow();
        }
        assertThat(countByKey(key)).isEqualTo(1);
    }

    // ---------------------------------------------------------------- invalid input

    @Test
    void missingRequiredFieldsReturn400WithFieldErrors() throws Exception {
        postJson("""
                {"type": "DEBIT", "amount": 10, "currency": "CAD", "occurredAt": "2026-12-10T15:00:00Z"}
                """)
                .andExpect(status().isBadRequest())
                .andExpect(header().string("Content-Type", "application/problem+json"))
                .andExpect(jsonPath("$.errors[?(@.field == 'transactionId')]").exists())
                .andExpect(jsonPath("$.errors[?(@.field == 'idempotencyKey')]").exists())
                .andExpect(jsonPath("$.errors[?(@.field == 'accountId')]").exists());
    }

    @Test
    void nonPositiveAmountReturns400() throws Exception {
        postJson(body("txn-" + uid(), "key-" + uid(), "acct-2001", "DEBIT", "0", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("amount"));
        postJson(body("txn-" + uid(), "key-" + uid(), "acct-2001", "DEBIT", "-5.00", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void unsupportedCurrencyReturns400() throws Exception {
        postJson(body("txn-" + uid(), "key-" + uid(), "acct-2001", "DEBIT", "1", "USD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("currency"));
    }

    @Test
    void invalidTypeReturns400() throws Exception {
        postJson(body("txn-" + uid(), "key-" + uid(), "acct-2001", "REFUND", "1", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void nonIsoTimestampReturns400() throws Exception {
        postJson(body("txn-" + uid(), "key-" + uid(), "acct-2001", "DEBIT", "1", "CAD", "10/12/2026 3pm"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void malformedJsonReturns400() throws Exception {
        postJson("{ this is not json").andExpect(status().isBadRequest());
    }

    @Test
    void clientSuppliedBalanceIsRejected() throws Exception {
        String json = validBody("txn-" + uid(), "key-" + uid()).replace("\"merchant\"", "\"balance\": 1000000, \"merchant\"");
        postJson(json).andExpect(status().isBadRequest());
    }

    @Test
    void unknownAccountReturns422() throws Exception {
        String key = "key-" + uid();
        postJson(body("txn-" + uid(), key, "acct-nope", "DEBIT", "1", "CAD", "2026-12-10T15:00:00Z"))
                .andExpect(status().isUnprocessableContent());
        assertThat(countByKey(key)).isZero();
    }

    // ---------------------------------------------------------------- database as last line of defence

    @Test
    void databaseRejectsInvalidRowsEvenIfApplicationValidationIsBypassed() {
        String insert = """
                INSERT INTO transactions (transaction_id, idempotency_key, request_hash, account_id, type,
                                          amount, currency, occurred_at, status)
                VALUES (:id, :key, repeat('a', 64), 'acct-2001', :type, :amount, 'CAD', now(), 'ACCEPTED')
                """;
        // amount must be > 0
        assertThatThrownBy(() -> jdbc.sql(insert).param("id", "db-" + uid()).param("key", "db-" + uid())
                .param("type", "DEBIT").param("amount", new java.math.BigDecimal("-1")).update())
                .isInstanceOf(DataIntegrityViolationException.class);
        // type must be DEBIT/CREDIT
        assertThatThrownBy(() -> jdbc.sql(insert).param("id", "db-" + uid()).param("key", "db-" + uid())
                .param("type", "REFUND").param("amount", java.math.BigDecimal.ONE).update())
                .isInstanceOf(DataIntegrityViolationException.class);
        // idempotency_key must be unique
        String key = "db-" + uid();
        jdbc.sql(insert).param("id", "db-" + uid()).param("key", key)
                .param("type", "DEBIT").param("amount", java.math.BigDecimal.ONE).update();
        assertThatThrownBy(() -> jdbc.sql(insert).param("id", "db-" + uid()).param("key", key)
                .param("type", "DEBIT").param("amount", java.math.BigDecimal.ONE).update())
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
