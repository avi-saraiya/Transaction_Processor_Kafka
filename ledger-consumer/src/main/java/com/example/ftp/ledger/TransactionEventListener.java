package com.example.ftp.ledger;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionCreatedEventParser;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.EnumMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka entry point for consumer group {@code ledger-service}.
 *
 * <p><b>Offset rule:</b> {@code ack.acknowledge()} runs only after {@link LedgerService#apply} has
 * returned, which means after its DB transaction COMMITTED. If anything throws, the offset is not
 * acknowledged and Kafka redelivers the record. The idempotent service makes that safe.
 *
 * <pre>
 *  crash before commit         → DB rolled back, offset not committed → redelivered → applied once
 *  crash after commit, pre-ack → DB has the entry, offset not committed → redelivered → DUPLICATE, skipped
 * </pre>
 */
@Component
public class TransactionEventListener {

    private final TransactionCreatedEventParser parser;
    private final LedgerService ledger;
    private final Timer processingTimer;
    private final Map<LedgerService.Outcome, Counter> outcomes = new EnumMap<>(LedgerService.Outcome.class);

    public TransactionEventListener(TransactionCreatedEventParser parser, LedgerService ledger, MeterRegistry meters) {
        this.parser = parser;
        this.ledger = ledger;
        this.processingTimer = Timer.builder("ledger.processing.duration")
                .description("Time to apply one event to the ledger (DB transaction included)")
                .register(meters);
        for (LedgerService.Outcome o : LedgerService.Outcome.values()) {
            // A low-cardinality tag (3 values). Never tag by account or transaction ID.
            outcomes.put(o, Counter.builder("ledger.events")
                    .description("Events handled by the ledger, by outcome")
                    .tag("outcome", o.name().toLowerCase())
                    .register(meters));
        }
    }

    @KafkaListener(topics = Topics.TRANSACTIONS_CREATED)
    public void onTransactionCreated(ConsumerRecord<String, String> record, Acknowledgment ack) {
        LedgerService.Outcome outcome = processingTimer.record(() -> {
            TransactionCreatedEvent event = parser.parse(record.value());
            return ledger.apply(event, record.partition(), record.offset());
        });
        // Reaching this line means the DB transaction committed.
        ack.acknowledge();
        outcomes.get(outcome).increment();
    }
}
