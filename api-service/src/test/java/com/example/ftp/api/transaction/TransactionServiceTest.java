package com.example.ftp.api.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.ftp.api.account.AccountRepository;
import com.example.ftp.api.outbox.OutboxRepository;
import com.example.ftp.api.transaction.Exceptions.ConflictException;
import com.example.ftp.api.transaction.Exceptions.UnprocessableTransactionException;
import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionType;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/**
 * Unit tests of every branch of the create() decision logic, with no database: repositories are
 * mocked. The integration tests prove the same behaviour against real PostgreSQL.
 */
class TransactionServiceTest {

    private TransactionRepository transactions;
    private AccountRepository accounts;
    private OutboxRepository outbox;
    private TransactionService service;

    private final CreateTransactionRequest request = new CreateTransactionRequest("txn-1", "key-1", "acct-2001",
            TransactionType.DEBIT, new BigDecimal("42.75"), "CAD", "Shop", Instant.parse("2026-12-10T15:00:00Z"));

    @BeforeEach
    void setUp() {
        transactions = mock(TransactionRepository.class);
        accounts = mock(AccountRepository.class);
        outbox = mock(OutboxRepository.class);
        service = new TransactionService(transactions, accounts, outbox, JsonMapper.builder().build());
    }

    private Transaction stored(String requestHash) {
        return new Transaction("txn-1", "key-1", requestHash, "acct-2001", TransactionType.DEBIT,
                new BigDecimal("42.75"), "CAD", "Shop", request.occurredAt(), TransactionStatus.ACCEPTED, null,
                Instant.now(), Instant.now());
    }

    @Test
    void newTransactionIsInsertedWithAnOutboxEventKeyedByAccount() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(accounts.findCurrency("acct-2001")).thenReturn(Optional.of("CAD"));
        when(transactions.insertIfAbsent(any())).thenReturn(true);
        when(transactions.findById("txn-1")).thenReturn(Optional.of(stored(RequestHasher.hash(request))));

        var result = service.create(request);

        assertThat(result.created()).isTrue();
        verify(outbox).insert(any(), eq("txn-1"), eq(Topics.TRANSACTIONS_CREATED), eq("acct-2001"),
                eq("TransactionCreated"), eq(1), anyString());
    }

    @Test
    void sameKeySameContentIsAReplayWithoutNewRowsOrEvents() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.of(stored(RequestHasher.hash(request))));

        var result = service.create(request);

        assertThat(result.created()).isFalse();
        verify(transactions, never()).insertIfAbsent(any());
        verify(outbox, never()).insert(any(), anyString(), anyString(), anyString(), anyString(), anyInt(), anyString());
    }

    @Test
    void sameKeyDifferentContentIsAConflict() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.of(stored("f".repeat(64))));

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(ConflictException.class);
        verify(transactions, never()).insertIfAbsent(any());
    }

    @Test
    void unknownAccountIsUnprocessable() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(accounts.findCurrency("acct-2001")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(UnprocessableTransactionException.class)
                .hasMessageContaining("does not exist");
    }

    @Test
    void currencyMismatchWithAccountIsUnprocessable() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(accounts.findCurrency("acct-2001")).thenReturn(Optional.of("USD"));

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(UnprocessableTransactionException.class)
                .hasMessageContaining("holds USD");
    }

    @Test
    void lostRaceOnSameKeyBecomesAReplay() {
        // The fast path saw nothing, but a concurrent identical request committed first.
        when(transactions.findByIdempotencyKey("key-1"))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(stored(RequestHasher.hash(request))));
        when(accounts.findCurrency("acct-2001")).thenReturn(Optional.of("CAD"));
        when(transactions.insertIfAbsent(any())).thenReturn(false);

        var result = service.create(request);

        assertThat(result.created()).isFalse();
        verify(outbox, never()).insert(any(), anyString(), anyString(), anyString(), anyString(), anyInt(), anyString());
    }

    @Test
    void transactionIdTakenByAnotherKeyIsAConflict() {
        when(transactions.findByIdempotencyKey("key-1")).thenReturn(Optional.empty());
        when(accounts.findCurrency("acct-2001")).thenReturn(Optional.of("CAD"));
        when(transactions.insertIfAbsent(any())).thenReturn(false);

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(ConflictException.class)
                .hasMessageContaining("transactionId");
    }
}
