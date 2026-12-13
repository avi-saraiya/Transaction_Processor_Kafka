# ADR 0003: Publish events through a transactional outbox

**Status:** Accepted

## Context
When a transaction is accepted, the API must both store it in PostgreSQL and announce it on Kafka. No transaction
spans both systems, so a naive "write, then send" (or "send, then write") can half-succeed:

- DB commit succeeds, Kafka send fails or the process crashes → a stored transaction nobody hears about (**lost event**).
- Kafka send succeeds, DB write fails → the ledger applies a transaction that doesn't exist (**ghost event**).

## Decision
The API writes the transaction row **and** an `outbox_events` row in **one** PostgreSQL transaction. A publisher
inside api-service polls the outbox and, for each due row:

1. **Claims** it with `UPDATE … WHERE event_id IN (SELECT … FOR UPDATE SKIP LOCKED)` and sets a 60 s lease.
2. **Sends** it to Kafka (key = `accountId`, `acks=all`, idempotent producer), with no DB connection or lock held.
3. **Records** the outcome in a short transaction: on success, `published_at` is set and the transaction moves `ACCEPTED → PENDING_PROCESSING`. On failure it is retried with exponential backoff (1 s doubling to 60 s), and after 50 attempts it is **parked** (kept, flagged with a metric and a log line, and re-queued by an operator).

## Alternatives considered
| Alternative | Why not |
|---|---|
| Dual write (DB then Kafka) | Loses events on a crash or timeout between the two writes. |
| Distributed transaction (XA / 2PC) | Kafka does not take part in XA; it would be slow and complex even if it did. |
| Kafka transactions | Atomic only across Kafka writes and offsets, not across PostgreSQL. |
| Change data capture (Debezium reading the WAL) | Avoids polling and is a good production choice, but adds Kafka Connect and Debezium to run and explain. Polling makes the mechanism visible. |
| Event sourcing (Kafka as the source of truth) | A much bigger change in design, and the API couldn't validate idempotency against a table. |

## Consequences
- **No lost or ghost events:** both rows commit or neither does (M3 tests include an injected outbox-insert failure that rolls back the transaction row).
- **The API stays available when Kafka is down:** POST keeps returning 201 and events are published when Kafka returns (M3, M7 e2e, M8 `kafka-down` demo).
- **Safe with several API instances**, thanks to `SKIP LOCKED` and the lease (4 concurrent publishers, each event published exactly once).
- Delivery is **at-least-once**: a crash or timeout after Kafka's ack but before `published_at` is recorded re-sends the event (observed in M3). Consumers must be idempotent (ADR 0004).

## Limitations
- **Polling** adds up to about 200 ms of latency and a cheap query when idle.
- **Throughput ceiling:** in M9 the publisher limited the live pipeline at about 277 tx/s on the test machine. Above that rate the backlog grows in the outbox table (the consumers stayed caught up).
- **Ordering under partial failure** (see ADR 0002).
- The outbox table grows without bound; production would archive published rows.
