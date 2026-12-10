-- V3: transactional outbox.
--
-- The API writes a transaction row AND its outbox row in ONE database transaction. Either both
-- exist or neither does. A separate publisher later reads unpublished rows and sends them to
-- Kafka. That avoids a "dual write" (DB + Kafka) that can half-succeed.
CREATE TABLE outbox_events (
    event_id         UUID           PRIMARY KEY,
    -- The business entity the event is about (transactionId).
    aggregate_id     VARCHAR(64)    NOT NULL,
    -- Kafka routing: target topic and record key (accountId, which gives per-account ordering).
    topic            VARCHAR(255)   NOT NULL,
    message_key      VARCHAR(64)    NOT NULL,
    event_type       VARCHAR(100)   NOT NULL,
    schema_version   INT            NOT NULL,
    payload          JSONB          NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),

    -- Publication state ------------------------------------------------------
    -- NULL until Kafka has acknowledged the record (acks=all).
    published_at     TIMESTAMPTZ,
    -- Number of publication attempts so far (incremented when a publisher claims the row).
    attempt_count    INT            NOT NULL DEFAULT 0,
    -- Earliest time the next attempt may run (exponential backoff after a failure).
    next_attempt_at  TIMESTAMPTZ    NOT NULL DEFAULT now(),
    -- Lease: while in the future, one publisher instance owns the row and others skip it.
    -- If that instance crashes, the lease expires and another instance takes over.
    locked_until     TIMESTAMPTZ,
    -- Set when max attempts are exhausted. The row is kept, never deleted, and waits for an operator.
    parked_at        TIMESTAMPTZ,
    last_error       VARCHAR(1000),

    CONSTRAINT outbox_attempt_count_non_negative CHECK (attempt_count >= 0)
);

-- Partial index: the publisher only scans unpublished, non-parked rows, so the index stays
-- small however many published rows build up.
CREATE INDEX outbox_events_pending_idx
    ON outbox_events (next_attempt_at, created_at)
    WHERE published_at IS NULL AND parked_at IS NULL;

CREATE INDEX outbox_events_aggregate_idx ON outbox_events (aggregate_id);
