package com.example.ftp.api.transaction;

import com.example.ftp.api.account.AccountRepository;
import com.example.ftp.api.transaction.Exceptions.ConflictException;
import com.example.ftp.api.transaction.Exceptions.TransactionNotFoundException;
import com.example.ftp.api.transaction.Exceptions.UnprocessableTransactionException;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business logic for accepting transactions, including idempotent request handling.
 *
 * <p>Request lifecycle for {@link #create}:
 * <ol>
 *   <li>Bean Validation has already rejected malformed input in the controller (400).</li>
 *   <li>Fast path: if the idempotency key exists, it is either a replay or a conflict.</li>
 *   <li>Check that the account exists and its currency matches (422 otherwise).</li>
 *   <li>INSERT ... ON CONFLICT DO NOTHING inside a DB transaction.</li>
 *   <li>If nothing was inserted, a concurrent request won the race or the transactionId is taken:
 *       re-read and decide between replay and conflict.</li>
 * </ol>
 */
@Service
public class TransactionService {

    private static final Logger log = LoggerFactory.getLogger(TransactionService.class);

    private final TransactionRepository transactions;
    private final AccountRepository accounts;

    public TransactionService(TransactionRepository transactions, AccountRepository accounts) {
        this.transactions = transactions;
        this.accounts = accounts;
    }

    /** Result of a create call: the stored transaction and whether this call created it. */
    public record CreateResult(Transaction transaction, boolean created) {
    }

    @Transactional
    public CreateResult create(CreateTransactionRequest request) {
        String hash = RequestHasher.hash(request);

        // 1. Fast path for retries: the key was seen before.
        var existing = transactions.findByIdempotencyKey(request.idempotencyKey());
        if (existing.isPresent()) {
            return replayOrConflict(existing.get(), hash);
        }

        // 2. Account must exist and use the request's currency. The FK and CHECK constraints
        //    enforce the same rules in the database. This check just gives a clearer error.
        String accountCurrency = accounts.findCurrency(request.accountId())
                .orElseThrow(() -> new UnprocessableTransactionException(
                        "Account '" + request.accountId() + "' does not exist"));
        if (!accountCurrency.equals(request.currency())) {
            throw new UnprocessableTransactionException("Account '" + request.accountId()
                    + "' holds " + accountCurrency + ", not " + request.currency());
        }

        // 3. Insert. Status starts at ACCEPTED: stored, not yet processed.
        Instant now = Instant.now();
        Transaction toInsert = new Transaction(request.transactionId(), request.idempotencyKey(), hash,
                request.accountId(), request.type(), request.amount(), request.currency(),
                request.merchant(), request.occurredAt(), TransactionStatus.ACCEPTED, null, now, now);

        if (transactions.insertIfAbsent(toInsert)) {
            Transaction saved = transactions.findById(request.transactionId()).orElseThrow();
            log.info("Transaction accepted transactionId={} accountId={} type={}",
                    saved.transactionId(), saved.accountId(), saved.type());
            return new CreateResult(saved, true);
        }

        // 4. Lost a race on the same idempotency key, or the transactionId is already used.
        var winner = transactions.findByIdempotencyKey(request.idempotencyKey());
        if (winner.isPresent()) {
            return replayOrConflict(winner.get(), hash);
        }
        throw new ConflictException("transactionId '" + request.transactionId()
                + "' already exists with a different idempotency key");
    }

    @Transactional(readOnly = true)
    public Transaction get(String transactionId) {
        return transactions.findById(transactionId)
                .orElseThrow(() -> new TransactionNotFoundException(transactionId));
    }

    private CreateResult replayOrConflict(Transaction existing, String requestHash) {
        if (existing.requestHash().equals(requestHash)) {
            log.info("Idempotent replay transactionId={}", existing.transactionId());
            return new CreateResult(existing, false);
        }
        throw new ConflictException("Idempotency key was already used for a different request");
    }
}
