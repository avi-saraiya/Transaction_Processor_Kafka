package com.example.ftp.fraud;

import com.example.ftp.events.TransactionCreatedEvent;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Evaluates each transaction once and stores the result. Idempotency works the same way as in the
 * ledger: check for an existing result, then let a UNIQUE key (the primary key) settle any race.
 */
@Service
public class FraudService {

    private static final Logger log = LoggerFactory.getLogger(FraudService.class);

    private final FraudRepository repo;
    private final FraudRules rules;
    private final FraudProperties props;

    public FraudService(FraudRepository repo, FraudRules rules, FraudProperties props) {
        this.repo = repo;
        this.rules = rules;
        this.props = props;
    }

    /** @return the new assessment, or empty if this transaction was already evaluated (duplicate). */
    @Transactional
    public Optional<FraudRules.Assessment> evaluate(TransactionCreatedEvent event, int partition, long offset) {
        if (repo.exists(event.transactionId())) {
            log.info("Duplicate event ignored (already evaluated) transactionId={} eventId={}",
                    event.transactionId(), event.eventId());
            return Optional.empty();
        }
        var history = repo.history(event.accountId(), event.occurredAt(), props.rules().velocity().window());
        FraudRules.Assessment assessment = rules.evaluate(event, history);

        boolean inserted = repo.insert(event.transactionId(), UUID.fromString(event.eventId()), event.accountId(),
                event.amount(), event.occurredAt(), assessment, partition, offset);
        if (!inserted) {
            return Optional.empty(); // lost a race to another delivery. The primary key decided.
        }
        log.info("Fraud evaluation transactionId={} score={} decision={} reasons=\"{}\"",
                event.transactionId(), assessment.riskScore(), assessment.decision(), assessment.reasonText());
        return Optional.of(assessment);
    }
}
