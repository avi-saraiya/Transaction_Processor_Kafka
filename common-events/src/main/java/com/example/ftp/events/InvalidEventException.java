package com.example.ftp.events;

/**
 * The event can never be processed as it stands: malformed JSON, missing fields, an unsupported
 * schema version, or data that contradicts the source of truth. Retrying cannot help, so these
 * are permanent failures (sent to the dead-letter topic in Milestone 6).
 */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }

    public InvalidEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
