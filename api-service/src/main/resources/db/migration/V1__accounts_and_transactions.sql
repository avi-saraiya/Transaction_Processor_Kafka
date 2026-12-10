-- V1: core schema for the Transaction API.
-- Educational simulation, synthetic data only.
--
-- Rule: every invariant the Java code checks is ALSO enforced here. The database is the
-- last line of defence: it still holds if there is a bug, a concurrent request or a manual SQL edit.

-- ---------------------------------------------------------------------------
-- accounts: simulated accounts. One currency per account.
-- `balance` is changed ONLY by the ledger consumer (Milestone 4). Clients never supply it.
-- ---------------------------------------------------------------------------
CREATE TABLE accounts (
    account_id       VARCHAR(64)    PRIMARY KEY,
    currency         CHAR(3)        NOT NULL,
    opening_balance  NUMERIC(19, 4) NOT NULL,
    balance          NUMERIC(19, 4) NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    CONSTRAINT accounts_currency_supported CHECK (currency IN ('CAD'))
);

-- ---------------------------------------------------------------------------
-- transactions: one row per accepted business transaction.
-- ---------------------------------------------------------------------------
CREATE TABLE transactions (
    -- Business identifier chosen by the client. The PK prevents two rows for one transaction.
    transaction_id   VARCHAR(64)    PRIMARY KEY,
    -- Idempotency key: a retried HTTP request must never create a second transaction.
    idempotency_key  VARCHAR(128)   NOT NULL,
    -- SHA-256 (hex) of the canonical request content. It tells an identical retry
    -- (same key, same hash) apart from misuse of a key (same key, different hash, answered with 409).
    request_hash     CHAR(64)       NOT NULL,
    account_id       VARCHAR(64)    NOT NULL REFERENCES accounts (account_id),
    type             VARCHAR(10)    NOT NULL,
    -- NUMERIC is exact decimal arithmetic. Never use FLOAT/REAL/DOUBLE for money.
    amount           NUMERIC(19, 4) NOT NULL,
    currency         CHAR(3)        NOT NULL,
    merchant         VARCHAR(200),
    occurred_at      TIMESTAMPTZ    NOT NULL,
    status           VARCHAR(32)    NOT NULL,
    -- Optional human-readable reason for REJECTED / PROCESSING_FAILED.
    status_reason    VARCHAR(500),
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),

    CONSTRAINT transactions_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT transactions_amount_positive        CHECK (amount > 0),
    CONSTRAINT transactions_type_valid             CHECK (type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT transactions_currency_supported     CHECK (currency IN ('CAD')),
    CONSTRAINT transactions_status_valid           CHECK (status IN (
        'ACCEPTED', 'PENDING_PROCESSING', 'PROCESSED', 'REJECTED', 'PROCESSING_FAILED'))
);

-- Look up an account's transactions in time order (fraud velocity rules, debugging).
CREATE INDEX transactions_account_occurred_idx ON transactions (account_id, occurred_at);
