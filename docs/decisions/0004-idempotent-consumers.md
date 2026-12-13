# ADR 0004: Make every consumer idempotent

**Status:** Accepted

## Context
Every event can be delivered more than once:
- the outbox re-sends after a crash or timeout following Kafka's ack (ADR 0003);
- a consumer that crashes after processing but before its offset is committed gets the record again (M9 experiment D);
- an operator replays dead-lettered records (M6).

For the ledger, a duplicate would be a double debit. "Exactly-once" across Kafka and PostgreSQL would need a
distributed transaction, which is not available (ADR 0003).

## Decision
Accept at-least-once delivery and make processing idempotent, so applying an event N times has the same effect as once:

1. **The effect and the proof of the effect commit together.** The ledger inserts a `ledger_entries` row, updates
   the balance and updates the transaction status in **one** DB transaction. Fraud inserts its `fraud_results` row
   the same way.
2. **Dedupe on the business key (`transaction_id`)**, not on `eventId`, so a re-emitted event with a new event ID
   is also caught. A `UNIQUE (transaction_id)` constraint (ledger) or primary key (fraud) is the final guard
   against races.
3. **Acknowledge the Kafka offset only after the DB commit.** A crash before the commit means redelivery and a
   clean re-apply; a crash after the commit means redelivery and a detected duplicate.
4. A duplicate is **counted**, not hidden: `ledger.events{outcome=duplicate}` and `fraud.events.duplicate`.

## Alternatives considered
| Alternative | Why not |
|---|---|
| Acknowledge before processing (at-most-once) | A crash loses the transaction silently. |
| Kafka exactly-once semantics (transactions, `read_committed`) | Covers Kafka → Kafka only. The side effect here is in PostgreSQL. |
| Dedupe on `eventId` only | Misses a re-emission with a new event ID. |
| Store offsets in PostgreSQL in the same transaction | Valid, and also exactly-once in effect, but it duplicates Kafka's offset management and complicates rebalancing. The business-key approach also covers duplicates that come from the producer side. |

## Consequences
- **Exactly-once effects** on top of at-least-once delivery. Verified by M4 failure injection (balance moved +77.00 once, not +231.00), the M7 e2e SIGKILL scenario, M9 experiment D (invariants OK after SIGKILL) and M9 experiment F (1000 re-produced events gave 0 new entries, an unchanged balance sum and +1000 counted duplicates per consumer).
- DLT replay is safe to repeat (M6: a second replay changed nothing).
- Offset commits can be batched (`AckMode.MANUAL`), because a few redeliveries after a crash are harmless.

## Limitations
- Each event costs at least one DB transaction with a commit fsync. M9 showed this is the throughput limit (B-diag: 2.3× faster with `synchronous_commit=off`, which is not acceptable for a ledger).
- Idempotency is per transaction. A *different* transaction with the same content is, correctly, a new transaction; client-side duplicates are handled by the API's idempotency key instead.
