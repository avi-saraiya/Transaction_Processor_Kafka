package com.example.ftp.consumer;

import com.example.ftp.events.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Builds the error handler shared by all consumers:
 *
 * <pre>
 *  listener throws
 *    │
 *    ├─ PERMANENT ──────────────────────────────────────────────► dead-letter now
 *    └─ TRANSIENT ─► retry in place: 0.5s, 1s, 2s, 4s ─ still failing ─► dead-letter
 *                                     └─ succeeds ─► normal ack
 *  dead-letter = publish ORIGINAL key/value/headers + diagnostic headers to transactions.created.DLT
 *                (same partition number), wait for the broker ack, THEN commit the offset and move on.
 * </pre>
 *
 * If the DLT publish itself fails, the recoverer throws, the offset is NOT committed, and the record
 * is retried. A record is never acknowledged unless it was processed or is safely in the DLT.
 */
public final class DeadLetterErrorHandlerFactory {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterErrorHandlerFactory.class);

    private DeadLetterErrorHandlerFactory() {
    }

    public static DefaultErrorHandler create(KafkaOperations<?, ?> template, ConsumerRetryProperties retry,
            MeterRegistry meters, DeadLetterCallback callback) {

        DeadLetterPublishingRecoverer dlpr = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(Topics.TRANSACTIONS_CREATED_DLT, record.partition()));
        dlpr.setFailIfSendResultIsError(true);
        dlpr.addHeadersFunction((record, ex) -> {
            RecordHeaders headers = new RecordHeaders();
            headers.add(DltHeaders.CLASSIFICATION,
                    FailureClassifier.classify(ex).name().getBytes(StandardCharsets.UTF_8));
            headers.add(DltHeaders.FAILED_AT, Instant.now().toString().getBytes(StandardCharsets.UTF_8));
            String error = rootMessage(ex);
            headers.add(DltHeaders.ERROR,
                    (error.length() > 500 ? error.substring(0, 500) : error).getBytes(StandardCharsets.UTF_8));
            headers.add(DltHeaders.ORIGINAL_TOPIC, record.topic().getBytes(StandardCharsets.UTF_8));
            headers.add(DltHeaders.ORIGINAL_PARTITION,
                    Integer.toString(record.partition()).getBytes(StandardCharsets.UTF_8));
            headers.add(DltHeaders.ORIGINAL_OFFSET, Long.toString(record.offset()).getBytes(StandardCharsets.UTF_8));
            return headers;
        });

        Map<FailureClassifier.Classification, Counter> deadLetters = new EnumMap<>(FailureClassifier.Classification.class);
        for (FailureClassifier.Classification c : FailureClassifier.Classification.values()) {
            deadLetters.put(c, Counter.builder("consumer.dead.letters")
                    .description("Records sent to the dead-letter topic, by failure classification")
                    .tag("classification", c.name().toLowerCase())
                    .register(meters));
        }
        Counter retries = Counter.builder("consumer.retries")
                .description("Failed delivery attempts that will be retried (transient failures)")
                .register(meters);

        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            FailureClassifier.Classification classification = FailureClassifier.classify(ex);
            dlpr.accept(record, ex); // throws if the DLT write fails, so the record will be retried
            deadLetters.get(classification).increment();
            log.error("Record DEAD-LETTERED classification={} topic={} partition={} offset={} key={} error={}",
                    classification, record.topic(), record.partition(), record.offset(), record.key(),
                    rootMessage(ex));
            if (callback != null) {
                try {
                    callback.afterDeadLettered(record, ex, classification);
                } catch (RuntimeException callbackError) {
                    log.error("Dead-letter callback failed (record is safely in the DLT)", callbackError);
                }
            }
        };

        var backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
        backOff.setInitialInterval(retry.initialInterval().toMillis());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // FailureClassifier is the single source of truth. Spring's own exception-class table can't
        // express SQLSTATE rules, so every exception is made "retryable" for Spring, and the
        // per-failure back-off decides: PERMANENT gets a zero-retry back-off and goes to the DLT at once.
        handler.setClassifications(Map.of(), true);
        handler.setBackOffFunction((record, ex) ->
                FailureClassifier.classify(ex) == FailureClassifier.Classification.PERMANENT
                        ? new FixedBackOff(0L, 0L)
                        : null); // null = use the default exponential back-off
        handler.setCommitRecovered(true);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int deliveryAttempt) {
                if (FailureClassifier.classify(ex) == FailureClassifier.Classification.TRANSIENT
                        && deliveryAttempt <= retry.maxRetries()) {
                    retries.increment();
                    log.warn("Transient failure, will retry attempt={} maxRetries={} topic={} partition={} offset={} "
                            + "error={}", deliveryAttempt, retry.maxRetries(), record.topic(), record.partition(),
                            record.offset(), rootMessage(ex));
                }
            }
        });
        return handler;
    }

    private static String rootMessage(Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
