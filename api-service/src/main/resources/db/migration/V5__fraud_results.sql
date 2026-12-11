-- V5: results of the educational fraud rules, written by fraud-consumer.
--
-- fraud-consumer reads and writes ONLY this table. It never touches transactions, accounts or
-- ledger tables, and there is deliberately no foreign key to them. This keeps the fraud service
-- independent of the ledger: it can be stopped, replayed or rebuilt on its own, close to a
-- database-per-service design.
--
-- These rules are simple, deterministic demonstrations. They are NOT real fraud detection.
CREATE TABLE fraud_results (
    -- One result per transaction. The primary key makes redelivered events harmless.
    transaction_id   VARCHAR(64)    PRIMARY KEY,
    event_id         UUID           NOT NULL,
    account_id       VARCHAR(64)    NOT NULL,
    amount           NUMERIC(19, 4) NOT NULL,
    -- Business time of the transaction (from the event). Velocity windows use this, not wall-clock
    -- time, so evaluation is deterministic when events are replayed.
    occurred_at      TIMESTAMPTZ    NOT NULL,
    risk_score       INT            NOT NULL,
    decision         VARCHAR(16)    NOT NULL,
    -- The rules that fired, with the facts that made them fire (explainability).
    reason           VARCHAR(1000)  NOT NULL,
    kafka_partition  INT            NOT NULL,
    kafka_offset     BIGINT         NOT NULL,
    evaluated_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),

    CONSTRAINT fraud_results_score_range    CHECK (risk_score BETWEEN 0 AND 100),
    CONSTRAINT fraud_results_decision_valid CHECK (decision IN ('LOW_RISK', 'REVIEW', 'HIGH_RISK'))
);

-- Per-account history lookups for the velocity and unusual-size rules.
CREATE INDEX fraud_results_account_time_idx ON fraud_results (account_id, occurred_at);
