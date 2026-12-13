# Explaining this project

Notes for explaining the system at three levels of detail, plus the trade-offs and questions most likely to come
up. Every number here comes from [experiments.md](experiments.md) or a test; none is an estimate.

> Educational simulation with synthetic data. Say so up front, and never describe it as production-ready.

## 30 seconds

> I built an event-driven financial transaction simulation in Java 21 and Spring Boot, using Kafka and PostgreSQL.
> A REST API accepts transactions and writes them, together with an outbox row, in one database transaction; a
> publisher then sends the events to Kafka. Two independent consumer groups process every event: a ledger that
> updates balances exactly once, and a simple fraud scorer. I focused on idempotency, failure recovery and measuring
> it. For example, I found that the real throughput bottleneck was PostgreSQL's commit latency, not Kafka.

## Two minutes

1. **Shape.** Three services: an API, a ledger consumer and a fraud consumer. They share one topic,
   `transactions.created` (3 partitions), and one PostgreSQL database. Prometheus and Grafana for monitoring;
   Docker Compose runs everything.
2. **Why Kafka.** The ledger and fraud both need every event and must be able to fail and catch up independently.
   Kafka's consumer groups give each service its own offsets on the same log, and new consumers need no producer
   change. A queue removes messages once consumed, and direct calls would couple their availability.
3. **The dual-write problem and the outbox.** You can't atomically write to PostgreSQL *and* Kafka. Commit, then
   crash before sending, and the event is lost. So the API writes the transaction and an "event to publish" row in
   one DB transaction, and a background publisher sends outbox rows to Kafka and marks them published. If Kafka is
   down, the API keeps accepting and events wait in the table.
4. **The price is at-least-once delivery.** A crash after Kafka's ack but before marking the row published means
   it's sent again. Consumer crashes and DLT replays also cause redelivery.
5. **Idempotent consumers.** The ledger writes the ledger entry, the balance update and the status in one DB
   transaction, guarded by `UNIQUE (transaction_id)`, and acknowledges the offset only after the commit. A redelivered
   event finds the entry and becomes a counted no-op. I tested this by re-producing 1000 processed events: zero new
   entries, an unchanged balance total, and 1000 duplicates counted.
6. **Ordering.** Events are keyed by `accountId`, so one account's events stay in one partition and are applied in
   order. That matters, because whether a debit is rejected depends on the credits before it.

## Five-minute deep dive: one transaction, end to end

| Step | What happens | What protects it |
|---|---|---|
| 1. `POST /api/v1/transactions` | Jackson rejects unknown fields (no client-supplied balance), Bean Validation checks the fields, the account and currency are checked (422 if wrong). | DB constraints repeat every rule (CHECK, FK, `NUMERIC(19,4)`). |
| 2. Idempotency | SHA-256 of the canonical content; `INSERT … ON CONFLICT (idempotency_key) DO NOTHING`, then a re-read. Same key and content → 200 replay; different content → 409. | The UNIQUE constraint settles concurrent retries (test: 8 simultaneous requests give 1×201, 7×200, 1 row). |
| 3. Same DB transaction | Insert an `outbox_events` row with the event JSON. Commit. Status `ACCEPTED`. | Both rows or neither. |
| 4. Publisher claim | Every 200 ms: `UPDATE … SET locked_until = now()+60s … FOR UPDATE SKIP LOCKED LIMIT 100`. | Several API instances take different rows; a crashed instance's lease expires. |
| 5. Send | Key = `accountId`, `acks=all`, idempotent producer, no DB lock held during the send. | A slow Kafka can't drain the DB pool. |
| 6. Record | Ack → `published_at`, status `PENDING_PROCESSING`. Failure → backoff from 1 s up to 60 s; parked after 50 attempts. | Nothing is ever silently dropped. |
| 7. Partition | `hash(accountId) % 3` picks the partition; each group assigns the partition to exactly one consumer thread. | Per-account order. |
| 8. Ledger transaction | Lock the account (`FOR NO KEY UPDATE`), lock the transaction row, check that the event matches the stored row, dedupe, apply or reject for insufficient funds, insert the entry, update the balance and status `PROCESSED`. Commit. | Fixed lock order (no deadlocks); `lock_timeout 2s`; UNIQUE backstop. |
| 9. Offset | `ack.acknowledge()` after the commit; offsets are committed in a batch after the poll. | A crash before the commit → redelivery and a clean apply; after the commit → a detected duplicate. |
| 10. Failure | Classified by SQLSTATE first. Transient: 0.5/1/2/4 s blocking retries, then the DLT. Permanent: DLT immediately. The ledger marks `PROCESSING_FAILED`. | The poison message doesn't block the partition; the original bytes are kept for replay. |
| 11. Fraud, in parallel | Group `fraud-service` reads the same event and scores it with deterministic rules in event time. It writes only `fraud_results` (PK = `transaction_id`). | Independent offsets; advisory only. |

**Recovery after a consumer crash (measured, experiment D).** SIGKILL of one of two ledger instances. A killed
process sends no LeaveGroup, so its partitions sit unprocessed until the 45 s session timeout expires. Then the
survivor is assigned all 3 partitions and catches up (lag peaked at 3134 and was back at 0 before the restart).
On restart, the cooperative-sticky assignor moved only one partition back. 6000/6000 transactions were processed,
with no duplicated or missing ledger effects. Worst latency: 49.7 s, which is the session timeout showing through.

## What the measurements showed (be ready to discuss)

- **Baseline:** at 200 tx/s offered, throughput kept up (≈ 200 tx/s) with warm p95 121–154 ms from API commit to
  ledger commit. The first run on freshly started JVMs had p95 5.5 s; warm-up matters.
- **Ceiling:** about 277 tx/s end to end, limited by the outbox publisher. The backlog built up in the outbox table, while Kafka
  consumer lag stayed small.
- **Scaling consumers:** 1 → 2 consumers gave +27% (316 → 403 tx/s); 3 and 4 gave nothing more. The 4th got no
  partition (3 partitions = at most 3 active consumers in a group).
- **The real bottleneck:** rerunning with `synchronous_commit=off` (a diagnostic only, never valid for a ledger) gave
  830 vs 364 tx/s. Every event costs a commit fsync on a shared database. **More partitions didn't help either**
  (720 vs 684 tx/s).
- Caveats to say out loud: one laptop under WSL2, single runs for B and C, and one broker.

## Trade-offs (pick at least two)

1. **Outbox vs dual write vs CDC.** I chose correctness and visibility (polling) over the lowest latency. The cost is up to
   200 ms of polling delay and a publisher ceiling; Debezium CDC would remove the polling at the cost of more infrastructure.
2. **At-least-once + idempotency vs exactly-once.** Kafka's exactly-once covers Kafka → Kafka only. I
   made the side effect idempotent instead. The cost is one DB transaction per event, which turned out to be the bottleneck.
3. **Blocking retries vs retry topics.** Retry topics keep the partition flowing but let later events for the same
   account overtake the failed one, which breaks the funds check. I accepted that a retried record delays its partition.
4. **Key = accountId.** Per-account order and parallelism across accounts, at the risk of hot accounts and a
   partition count that is hard to change.
5. **Advisory fraud (separate groups).** Independence and availability, but fraud can't block a payment. A real
   system needs a synchronous pre-authorisation step.
6. **Shared database.** Simple, with strong FK integrity and an always-current status, but it couples the services and became
   the shared throughput limit.

## Likely questions

| Question | Short answer |
|---|---|
| Why not just call the ledger from the API? | It couples availability and latency, and adding a consumer would mean changing the producer. |
| What if Kafka is down? | The API still returns 201; events wait in the outbox and publish when Kafka returns (tested in M3, M7 e2e and the M8 demo). |
| What if the API crashes after the Kafka ack? | The row isn't marked published, the lease expires and it's re-sent with the same eventId. The consumers dedupe it. |
| How do you know a timeout means failure? | You don't. A timed-out send was actually appended by the broker (seen in an M3 test), so the test accepts 1 or 2 copies. |
| Why dedupe on transactionId and not eventId? | A replay or re-emission could carry a new eventId. The business key catches both. |
| What does adding a consumer do? | Within a group, it shares out the partitions. Beyond the partition count, it idles (measured). |
| How would you go faster? | Batch several records per DB transaction (fewer commits), CDC instead of polling, faster storage. Not more partitions. |
| How do you know nothing was double-applied? | `scripts/verify-ledger.sh`: one entry per transaction, balance = opening + credits − debits, no negatives, run after every experiment. |
| What about broker failure? | Not tested: one broker, RF=1. ADR 0007 describes RF=3, min ISR 2, and the expected behaviour. |

## Limitations to state up front
- Synthetic data, an educational simulation, not production-ready, no authentication or TLS.
- A single broker (no replication), one shared database, and a single-entry ledger (not double-entry).
- Fraud is post-hoc and rule-based; outbox ordering can break under partial publish failure.
- Performance numbers come from one machine with small samples.
