package com.example.ftp.ledger;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEvent;
import com.example.ftp.events.TransactionCreatedEventParser;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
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
    private final Timer publishToApply;
    private final Map<LedgerService.Outcome, Counter> outcomes = new EnumMap<>(LedgerService.Outcome.class);

    public TransactionEventListener(TransactionCreatedEventParser parser, LedgerService ledger, MeterRegistry meters) {
        this.parser = parser;
        this.ledger = ledger;
        this.processingTimer = Timer.builder("ledger.processing.duration")
                .description("Time to apply one event to the ledger (DB transaction included)")
                .register(meters);
        this.publishToApply = Timer.builder("ledger.publish.to.apply.latency")
                .description("From the outbox publisher sending the event to the ledger committing it")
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
        // Correlation fields for every log line written while handling this record. With structured
        // (JSON) logging they become searchable fields. High-cardinality IDs belong in logs, not metrics.
        MDC.put("kafka.partition", Integer.toString(record.partition()));
        MDC.put("kafka.offset", Long.toString(record.offset()));
        try {
            TransactionCreatedEvent[] parsed = new TransactionCreatedEvent[1];
            LedgerService.Outcome outcome = processingTimer.record(() -> {
                TransactionCreatedEvent event = parser.parse(record.value());
                parsed[0] = event;
                MDC.put("transactionId", event.transactionId());
                MDC.put("eventId", event.eventId());
                return ledger.apply(event, record.partition(), record.offset());
            });
            // Reaching this line means the DB transaction committed.
            ack.acknowledge();
            outcomes.get(outcome).increment();
            Instant publishedAt = parsed[0].publishedAt();
            if (outcome != LedgerService.Outcome.DUPLICATE && publishedAt != null) {
                Duration latency = Duration.between(publishedAt, Instant.now());
                if (!latency.isNegative()) {
                    publishToApply.record(latency);
                }
            }
        } finally {
            MDC.remove("kafka.partition");
            MDC.remove("kafka.offset");
            MDC.remove("transactionId");
            MDC.remove("eventId");
        }
    }
}
