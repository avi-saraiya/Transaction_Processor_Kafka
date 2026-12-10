-- V4: simulated account ledger, written by ledger-consumer.
--
-- Correctness rule: a ledger entry (the proof that a transaction was applied) and the balance
-- change are committed in the SAME database transaction. A UNIQUE constraint on transaction_id
-- is the final guard against applying one transaction twice.

CREATE TABLE ledger_entries (
    -- An identity column grows with insert order, which makes per-account application order visible.
    ledger_entry_id  BIGINT         GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id   VARCHAR(64)    NOT NULL REFERENCES transactions (transaction_id),
    -- The event that caused this entry (for tracing and duplicate diagnosis).
    event_id         UUID           NOT NULL,
    account_id       VARCHAR(64)    NOT NULL REFERENCES accounts (account_id),
    entry_type       VARCHAR(10)    NOT NULL,
    -- Always positive. entry_type gives the direction.
    amount           NUMERIC(19, 4) NOT NULL,
    -- Account balance immediately after this entry: an audit trail of the running balance.
    balance_after    NUMERIC(19, 4) NOT NULL,
    -- Where the event came from in Kafka (debugging, replay analysis).
    kafka_partition  INT            NOT NULL,
    kafka_offset     BIGINT         NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT now(),

    CONSTRAINT ledger_entries_transaction_unique UNIQUE (transaction_id),
    CONSTRAINT ledger_entries_type_valid         CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    CONSTRAINT ledger_entries_amount_positive    CHECK (amount > 0)
);

CREATE INDEX ledger_entries_account_idx ON ledger_entries (account_id, ledger_entry_id);

-- Simulated accounts cannot go negative. The ledger consumer rejects such debits as a
-- business outcome, and this CHECK is the database-level backstop.
ALTER TABLE accounts
    ADD CONSTRAINT accounts_balance_non_negative CHECK (balance >= 0);
