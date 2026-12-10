package com.example.ftp.api.transaction;

/** Domain exceptions raised by {@link TransactionService}. Each maps to one HTTP status. */
public final class Exceptions {

    private Exceptions() {
    }

    /** The idempotency key or transactionId was already used for a materially different request (409). */
    public static class ConflictException extends RuntimeException {
        public ConflictException(String message) {
            super(message);
        }
    }

    /** The request is well-formed but refers to an account that does not exist or has another currency (422). */
    public static class UnprocessableTransactionException extends RuntimeException {
        public UnprocessableTransactionException(String message) {
            super(message);
        }
    }

    /** No transaction with the requested id (404). */
    public static class TransactionNotFoundException extends RuntimeException {
        public TransactionNotFoundException(String transactionId) {
            super("Transaction '" + transactionId + "' was not found");
        }
    }
}
