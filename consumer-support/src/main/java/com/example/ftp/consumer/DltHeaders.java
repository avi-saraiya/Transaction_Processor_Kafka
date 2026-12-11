package com.example.ftp.consumer;

/**
 * Extra headers this project adds to dead-letter records. Spring adds its standard
 * {@code kafka_dlt-*} headers too: exception class and message, stack trace, original
 * topic/partition/offset/timestamp and consumer group.
 */
public final class DltHeaders {

    /** TRANSIENT (retries exhausted) or PERMANENT (never retried). */
    public static final String CLASSIFICATION = "x-dlt-classification";
    /** ISO-8601 instant when the record was dead-lettered. */
    public static final String FAILED_AT = "x-dlt-failed-at";
    /** Root cause as "SimpleClassName: message". Spring's exception-message header holds the listener wrapper's message. */
    public static final String ERROR = "x-dlt-error";
    /** Plain-text copies of where the record came from. Spring's kafka_dlt-original-* are binary ints/longs. */
    public static final String ORIGINAL_TOPIC = "x-dlt-original-topic";
    public static final String ORIGINAL_PARTITION = "x-dlt-original-partition";
    public static final String ORIGINAL_OFFSET = "x-dlt-original-offset";

    private DltHeaders() {
    }
}
