package com.example.ftp.ledger;

import com.example.ftp.consumer.ConsumerErrorHandlingConfiguration;
import com.example.ftp.consumer.DeadLetterCallback;
import com.example.ftp.events.TransactionCreatedEventParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
@Import(ConsumerErrorHandlingConfiguration.class)
class LedgerConfiguration {

    private static final Logger log = LoggerFactory.getLogger(LedgerConfiguration.class);

    @Bean
    TransactionCreatedEventParser transactionCreatedEventParser(JsonMapper json) {
        return new TransactionCreatedEventParser(json);
    }

    /**
     * After the ledger dead-letters an event, make the transaction's status honest: PROCESSING_FAILED.
     * This is best-effort. The payload may be too broken to find a transactionId, and the DB may be
     * the thing that is down.
     */
    @Bean
    DeadLetterCallback markTransactionProcessingFailed(LedgerRepository repo, JsonMapper json) {
        return (record, failure, classification) -> {
            String transactionId = transactionIdOf(json, record.value());
            if (transactionId == null) {
                log.warn("Dead-lettered record has no readable transactionId; status not updated offset={}",
                        record.offset());
                return;
            }
            String reason = classification + ": " + rootMessage(failure);
            repo.markProcessingFailed(transactionId, reason.length() > 500 ? reason.substring(0, 500) : reason);
        };
    }

    private static String transactionIdOf(JsonMapper json, Object value) {
        if (!(value instanceof String s)) {
            return null;
        }
        try {
            JsonNode id = json.readTree(s).get("transactionId");
            return id == null || !id.isString() ? null : id.asString();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String rootMessage(Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getMessage();
    }
}
