package com.example.ftp.fraud;

import com.example.ftp.events.Topics;
import com.example.ftp.events.TransactionCreatedEventParser;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.EnumMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka entry point for consumer group {@code fraud-service}. It reads the SAME topic as the ledger,
 * but as a different group, so it gets every event independently and keeps its own offsets.
 * It acknowledges only after the result is committed, just like the ledger.
 */
@Component
public class FraudEventListener {

    private final TransactionCreatedEventParser parser;
    private final FraudService fraud;
    private final Timer processingTimer;
    private final Counter duplicates;
    private final Map<FraudRules.Decision, Counter> decisions = new EnumMap<>(FraudRules.Decision.class);

    public FraudEventListener(TransactionCreatedEventParser parser, FraudService fraud, MeterRegistry meters) {
        this.parser = parser;
        this.fraud = fraud;
        this.processingTimer = Timer.builder("fraud.processing.duration")
                .description("Time to evaluate and store one fraud result").register(meters);
        this.duplicates = Counter.builder("fraud.events.duplicate")
                .description("Redelivered events skipped because a result already exists").register(meters);
        for (FraudRules.Decision d : FraudRules.Decision.values()) {
            decisions.put(d, Counter.builder("fraud.evaluations")
                    .description("Fraud evaluations by decision")
                    .tag("decision", d.name().toLowerCase())
                    .register(meters));
        }
    }

    @KafkaListener(topics = Topics.TRANSACTIONS_CREATED)
    public void onTransactionCreated(ConsumerRecord<String, String> record, Acknowledgment ack) {
        MDC.put("kafka.partition", Integer.toString(record.partition()));
        MDC.put("kafka.offset", Long.toString(record.offset()));
        try {
            var result = processingTimer.record(() -> {
                var event = parser.parse(record.value());
                MDC.put("transactionId", event.transactionId());
                MDC.put("eventId", event.eventId());
                return fraud.evaluate(event, record.partition(), record.offset());
            });
            ack.acknowledge(); // the DB transaction has committed
            result.ifPresentOrElse(a -> decisions.get(a.decision()).increment(), duplicates::increment);
        } finally {
            MDC.remove("kafka.partition");
            MDC.remove("kafka.offset");
            MDC.remove("transactionId");
            MDC.remove("eventId");
        }
    }
}
