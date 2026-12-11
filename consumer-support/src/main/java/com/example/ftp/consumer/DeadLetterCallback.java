package com.example.ftp.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Optional hook a consumer can provide. It is called after a record has been safely written to
 * the dead-letter topic, for example so the ledger can mark the transaction PROCESSING_FAILED.
 * It must not throw. The record is already safe in the DLT.
 */
@FunctionalInterface
public interface DeadLetterCallback {

    void afterDeadLettered(ConsumerRecord<?, ?> record, Exception failure, FailureClassifier.Classification classification);
}
