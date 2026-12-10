package com.example.ftp.ledger;

import com.example.ftp.events.InvalidEventException;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionType;
import com.example.ftp.ledger.LedgerRepository.AccountRow;
import com.example.ftp.ledger.LedgerRepository.EntryRow;
import com.example.ftp.ledger.LedgerRepository.TransactionRow;
import java.math.BigDecimal;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Applies a TransactionCreated event to the simulated ledger <b>exactly once</b>, even when Kafka
 * delivers it more than once.
 *
 * <p>All steps run in ONE PostgreSQL transaction:
 * <pre>
 *  1. lock account row          (serialises all work on this account)
 *  2. lock transaction row      (source of truth; the event must agree with it)
 *  3. already applied?          ledger entry exists / already REJECTED  → DUPLICATE (no change)
 *  4. compute new balance       DEBIT subtracts, CREDIT adds
 *  5. would go negative?        mark REJECTED (business outcome, not retried)
 *  6. insert ledger entry + update balance + mark PROCESSED
 * COMMIT  → only now may the Kafka offset be acknowledged
 * </pre>
 * Because the entry (the proof of application) and the balance change commit together, a crash can
 * never leave "balance changed but no proof", which would double-apply on redelivery.
 */
@Service
public class LedgerService {

    private static final Logger log = LoggerFactory.getLogger(LedgerService.class);

    public enum Outcome { APPLIED, REJECTED, DUPLICATE }

    private final LedgerRepository repo;

    public LedgerService(LedgerRepository repo) {
        this.repo = repo;
    }

    @Transactional
    public Outcome apply(TransactionCreatedEvent event, int partition, long offset) {
        AccountRow account = repo.lockAccount(event.accountId())
                .orElseThrow(() -> new InvalidEventException("Unknown account " + event.accountId()));
        TransactionRow txn = repo.lockTransaction(event.transactionId())
                .orElseThrow(() -> new InvalidEventException("Unknown transaction " + event.transactionId()));
        requireEventMatchesSourceOfTruth(event, txn, account);

        // --- Idempotency: has this transaction already been decided? ---
        var existing = repo.findEntry(event.transactionId());
        if (existing.isPresent()) {
            requireSameEffect(existing.get(), event);
            log.info("Duplicate event ignored (already applied) transactionId={} eventId={} partition={} offset={}",
                    event.transactionId(), event.eventId(), partition, offset);
            return Outcome.DUPLICATE;
        }
        if ("REJECTED".equals(txn.status())) {
            log.info("Duplicate event ignored (already rejected) transactionId={} eventId={}",
                    event.transactionId(), event.eventId());
            return Outcome.DUPLICATE;
        }

        // --- Business rule: simulated accounts cannot go below zero ---
        BigDecimal newBalance = LedgerMath.balanceAfter(account.balance(), event.type(), event.amount());
        if (newBalance.signum() < 0) {
            repo.markTransaction(event.transactionId(), "REJECTED", "Insufficient funds");
            log.info("Transaction rejected: insufficient funds transactionId={} accountId={}",
                    event.transactionId(), event.accountId());
            return Outcome.REJECTED;
        }

        // --- Apply: proof + effect + status, all in this one DB transaction ---
        boolean inserted = repo.insertEntry(event.transactionId(), UUID.fromString(event.eventId()),
                event.accountId(), event.type(), event.amount(), newBalance, partition, offset);
        if (!inserted) {
            // Unreachable while the account lock is held. The UNIQUE constraint is the backstop.
            return Outcome.DUPLICATE;
        }
        repo.updateBalance(event.accountId(), newBalance);
        repo.markTransaction(event.transactionId(), "PROCESSED", null);
        log.info("Transaction applied transactionId={} accountId={} type={} partition={} offset={}",
                event.transactionId(), event.accountId(), event.type(), partition, offset);
        return Outcome.APPLIED;
    }

    /**
     * The event is a message ABOUT the transaction. The transactions row is the source of truth.
     * Any disagreement means corruption or a bug, and applying it would put wrong money in the ledger.
     */
    private static void requireEventMatchesSourceOfTruth(TransactionCreatedEvent e, TransactionRow t, AccountRow a) {
        boolean matches = t.accountId().equals(e.accountId())
                && t.type() == e.type()
                && t.amount().compareTo(e.amount()) == 0
                && t.currency().equals(e.currency())
                && a.currency().equals(e.currency());
        if (!matches) {
            throw new InvalidEventException("Event contradicts stored transaction " + e.transactionId());
        }
    }

    /** A redelivered event must describe the same effect as the entry already recorded. */
    private static void requireSameEffect(EntryRow entry, TransactionCreatedEvent e) {
        boolean same = entry.accountId().equals(e.accountId())
                && entry.entryType() == e.type()
                && entry.amount().compareTo(e.amount()) == 0;
        if (!same) {
            throw new InvalidEventException("Duplicate event for " + e.transactionId()
                    + " does not match the existing ledger entry");
        }
    }

    /** Pure arithmetic, kept separate so it is unit-testable. */
    static final class LedgerMath {
        private LedgerMath() {
        }

        static BigDecimal balanceAfter(BigDecimal balance, TransactionType type, BigDecimal amount) {
            return switch (type) {
                case DEBIT -> balance.subtract(amount);
                case CREDIT -> balance.add(amount);
            };
        }
    }
}
