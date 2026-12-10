package com.example.ftp.api.transaction;

/**
 * Processing status of a transaction. Each value means something precise:
 *
 * <ul>
 *   <li>{@link #ACCEPTED}: validated and durably stored by the API. Nothing downstream has
 *       happened yet. "Accepted" is NOT "processed".</li>
 *   <li>{@link #PENDING_PROCESSING}: its event has been published to Kafka (set by the outbox
 *       publisher, Milestone 3) and is waiting for the ledger consumer.</li>
 *   <li>{@link #PROCESSED}: the ledger consumer applied it to the account balance.</li>
 *   <li>{@link #REJECTED}: the ledger refused it for a business reason, such as insufficient
 *       funds. This is a final business outcome, not an error, and is never retried.</li>
 *   <li>{@link #PROCESSING_FAILED}: technical processing failed permanently (the event went to the
 *       dead-letter topic) and needs investigation.</li>
 * </ul>
 */
public enum TransactionStatus {
    ACCEPTED,
    PENDING_PROCESSING,
    PROCESSED,
    REJECTED,
    PROCESSING_FAILED
}
