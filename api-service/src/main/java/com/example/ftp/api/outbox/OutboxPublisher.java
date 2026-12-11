package com.example.ftp.api.outbox;

import com.example.ftp.api.transaction.TransactionRepository;
import com.example.ftp.events.EventHeaders;
import com.example.ftp.events.TransactionCreatedEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Publishes pending outbox rows to Kafka. Each cycle has three phases, and only the first and
 * last touch the database. No DB transaction or lock is open while waiting on Kafka.
 *
 * <pre>
 *  1. CLAIM    short DB statement: lease up to N due rows (FOR UPDATE SKIP LOCKED)
 *  2. SEND     no DB activity: send every record, then wait for each broker acknowledgement
 *  3. RECORD   short DB transaction per row:
 *                success → published_at = now(), transaction status → PENDING_PROCESSING
 *                failure → release the lease, schedule a retry with backoff (or park)
 * </pre>
 *
 * <p><b>The crash window.</b> If the process dies after Kafka acknowledged a record but before
 * phase 3 commits, the row is still unpublished. When the lease expires it is sent again.
 * Consumers therefore see the same {@code eventId} more than once and <b>must be idempotent</b>.
 * This is the price of avoiding a distributed transaction between PostgreSQL and Kafka:
 * delivery is at-least-once, never at-most-once.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outbox;
    private final TransactionRepository transactions;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final JsonMapper json;
    private final OutboxProperties props;

    private final Counter published;
    private final Counter failures;
    private final Counter parked;

    public OutboxPublisher(OutboxRepository outbox, TransactionRepository transactions,
            KafkaTemplate<String, String> kafka, TransactionTemplate tx, JsonMapper json,
            OutboxProperties props, MeterRegistry meters) {
        this.outbox = outbox;
        this.transactions = transactions;
        this.kafka = kafka;
        this.tx = tx;
        this.json = json;
        this.props = props;

        // Metric names carry no transaction or account IDs (high cardinality). IDs go in logs.
        this.published = Counter.builder("outbox.events.published")
                .description("Outbox events acknowledged by Kafka").register(meters);
        this.failures = Counter.builder("outbox.publish.failures")
                .description("Failed outbox publish attempts (each will be retried)").register(meters);
        this.parked = Counter.builder("outbox.events.parked.total")
                .description("Outbox events parked after exhausting max attempts").register(meters);
        Gauge.builder("outbox.events.pending", outbox, OutboxRepository::countPending)
                .description("Unpublished, non-parked outbox rows (publisher backlog)").register(meters);
        // Not "outbox.events.parked": Prometheus would map it to the same base name as the counter
        // outbox.events.parked.total (outbox_events_parked), and the registry would silently drop it.
        Gauge.builder("outbox.parked.rows", outbox, OutboxRepository::countParked)
                .description("Parked outbox rows awaiting operator action").register(meters);
        Gauge.builder("outbox.oldest.pending.age.seconds", outbox, OutboxRepository::oldestPendingAgeSeconds)
                .description("Age of the oldest unpublished outbox row").register(meters);
    }

    /** Result of one publishing cycle (useful for tests and logs). */
    public record CycleResult(int claimed, int published, int failed) {
    }

    /** Runs one claim, send, record cycle. Safe to call concurrently from many instances. */
    public CycleResult publishPending() {
        List<OutboxEvent> batch = outbox.claimBatch(props.batchSize(), props.lease());
        if (batch.isEmpty()) {
            return new CycleResult(0, 0, 0);
        }

        // --- Phase 2a: hand every record to the producer (asynchronous, pipelined) ---
        List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>(batch.size());
        RuntimeException sendAborted = null;
        for (OutboxEvent event : batch) {
            if (sendAborted != null) {
                // Kafka is clearly unreachable (send() itself failed). Don't block max.block.ms per row.
                futures.add(CompletableFuture.failedFuture(sendAborted));
                continue;
            }
            try {
                futures.add(kafka.send(toRecord(event)));
            } catch (RuntimeException e) {
                sendAborted = e;
                futures.add(CompletableFuture.failedFuture(e));
            }
        }

        // --- Phase 2b + 3: wait for each acknowledgement, then record the outcome ---
        int ok = 0;
        int failed = 0;
        for (int i = 0; i < batch.size(); i++) {
            OutboxEvent event = batch.get(i);
            try {
                SendResult<String, String> result = futures.get(i)
                        .get(props.sendTimeout().toMillis(), TimeUnit.MILLISECONDS);
                recordSuccess(event);
                ok++;
                log.debug("Outbox event published eventId={} transactionId={} partition={} offset={}",
                        event.eventId(), event.aggregateId(),
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                recordFailure(event, e);
                failed++;
            } catch (Exception e) {
                recordFailure(event, e);
                failed++;
            }
        }
        if (failed > 0) {
            log.warn("Outbox cycle finished claimed={} published={} failed={}", batch.size(), ok, failed);
        } else {
            log.debug("Outbox cycle finished claimed={} published={}", batch.size(), ok);
        }
        return new CycleResult(batch.size(), ok, failed);
    }

    private ProducerRecord<String, String> toRecord(OutboxEvent event) {
        // Stamp publishedAt at send time. The stored payload stays exactly as written.
        TransactionCreatedEvent payload = json.readValue(event.payload(), TransactionCreatedEvent.class)
                .withPublishedAt(Instant.now());
        // Key = accountId: all events of one account go to one partition, which keeps them ordered.
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.topic(), event.messageKey(), json.writeValueAsString(payload));
        record.headers()
                .add(EventHeaders.EVENT_ID, bytes(event.eventId().toString()))
                .add(EventHeaders.EVENT_TYPE, bytes(event.eventType()))
                .add(EventHeaders.SCHEMA_VERSION, bytes(Integer.toString(event.schemaVersion())));
        return record;
    }

    private void recordSuccess(OutboxEvent event) {
        try {
            tx.executeWithoutResult(status -> {
                outbox.markPublished(event.eventId());
                transactions.markPendingProcessing(event.aggregateId());
            });
            published.increment();
        } catch (RuntimeException e) {
            // Published to Kafka, but the DB update failed: the crash window. The lease expires and
            // the event is published again. Consumers dedupe on eventId / transactionId.
            log.error("Event published but outbox row could not be marked; it will be re-published "
                    + "eventId={} transactionId={}", event.eventId(), event.aggregateId(), e);
        }
    }

    private void recordFailure(OutboxEvent event, Exception e) {
        failures.increment();
        Throwable cause = (e instanceof ExecutionException && e.getCause() != null) ? e.getCause() : e;
        Duration backoff = Backoff.after(event.attemptCount(), props.initialBackoff(), props.maxBackoff());
        String error = cause.getClass().getSimpleName() + ": " + cause.getMessage();
        try {
            boolean isParked = outbox.markFailed(event.eventId(), error, backoff, props.maxAttempts());
            if (isParked) {
                parked.increment();
                log.error("Outbox event PARKED after {} attempts eventId={} transactionId={} lastError={}",
                        event.attemptCount(), event.eventId(), event.aggregateId(), error);
            } else {
                log.warn("Outbox publish failed; retry scheduled eventId={} transactionId={} attempt={} "
                        + "retryInMs={} error={}", event.eventId(), event.aggregateId(), event.attemptCount(),
                        backoff.toMillis(), error);
            }
        } catch (RuntimeException dbError) {
            // DB is also unavailable. The lease expires on its own and the row is retried later.
            log.error("Could not record outbox failure eventId={}", event.eventId(), dbError);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
