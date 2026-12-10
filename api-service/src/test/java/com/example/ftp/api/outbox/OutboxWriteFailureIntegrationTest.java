package com.example.ftp.api.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;

import com.example.ftp.api.ApiIntegrationTest;
import com.example.ftp.api.transaction.CreateTransactionRequest;
import com.example.ftp.api.transaction.TransactionService;
import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * If the outbox INSERT fails, the transaction INSERT must be rolled back too. Otherwise a transaction
 * would exist with no event, and downstream services would never hear about it.
 *
 * <p>Lives in its own class because the spy bean gives it a separate Spring context.
 */
@ApiIntegrationTest
class OutboxWriteFailureIntegrationTest {

    @MockitoSpyBean OutboxRepository outbox;
    @Autowired TransactionService service;
    @Autowired JdbcClient jdbc;

    @Test
    void failedOutboxInsertRollsBackTheTransactionRow() {
        doThrow(new DataAccessResourceFailureException("simulated outbox write failure"))
                .when(outbox).insert(any(), anyString(), anyString(), anyString(), anyString(), anyInt(), anyString());

        String txn = "txn-" + UUID.randomUUID();
        var request = new CreateTransactionRequest(txn, "key-" + txn, "acct-2001", TransactionType.CREDIT,
                new BigDecimal("10.00"), "CAD", null, Instant.parse("2026-12-10T15:00:00Z"));

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(DataAccessResourceFailureException.class);

        Integer rows = jdbc.sql("SELECT count(*) FROM transactions WHERE transaction_id = :id")
                .param("id", txn).query(Integer.class).single();
        assertThat(rows).isZero();
    }
}
