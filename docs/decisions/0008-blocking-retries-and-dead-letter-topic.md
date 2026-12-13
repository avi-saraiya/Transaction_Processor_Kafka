# ADR 0008: Blocking retries plus a dead-letter topic, not retry topics

**Status:** Accepted

## Context
Consumer failures fall into three classes: business outcomes (insufficient funds, which is not an error),
transient failures (lock timeout, lost DB connection, deadlock) and permanent failures (malformed JSON, an event
that contradicts the stored transaction). Spring's default handler retried everything 10 times without delay and
then **skipped** the record, losing it.

## Decision
- One shared policy in `consumer-support`. `FailureClassifier` decides TRANSIENT or PERMANENT, **checking the SQLSTATE first**: PostgreSQL's `55P03` lock timeout reaches Spring as a non-transient `UncategorizedSQLException`, a bug found with a real lock in M6.
- Transient failures: **blocking, in-place retries** with exponential backoff (0.5 s, 1 s, 2 s, 4 s), then the DLT.
- Permanent failures: straight to `transactions.created.DLT`, with no retries.
- Dead-letter records keep the original key and payload byte for byte, plus diagnostic headers. The offset is committed only after the DLT write is acknowledged.
- When the ledger dead-letters an event, the transaction becomes `PROCESSING_FAILED`. Replay is a manual, runbook-driven step (`scripts/replay-dlt.sh`).

## Alternatives considered
| Alternative | Why not |
|---|---|
| Non-blocking retry topics (`retry-1`, `retry-2`, …) | The partition keeps flowing, so later events for the **same account overtake** the one being retried. That breaks per-account ordering (ADR 0002), which the funds check depends on. |
| Infinite retries | One poison message would block its partition (every account hashed there) forever. |
| Log and skip | The record is lost; nobody can diagnose or reprocess it. |

## Consequences
- A permanent failure costs zero retries and doesn't block the partition (M6 test: a malformed record, then a valid one on the same partition, which is processed).
- Ordering is preserved while a transient failure is retried.
- Every failure is visible: `consumer.retries`, `consumer.dead.letters{classification}` and Grafana panels (M8).

## Limitations
- While one record is retried, its whole partition waits (up to about 7.5 s of backoff plus lock waits).
- A long outage (longer than the bounded retries) dead-letters every event in that window, and each then needs a replay.
- A replayed event is applied *after* newer events for the same account, which can change the outcome of a funds check.
