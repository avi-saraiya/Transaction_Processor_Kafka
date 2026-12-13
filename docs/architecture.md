# Architecture overview

> Educational simulation. Synthetic data only. Not a payment processor.

```text
                         HTTP
  Client / Load Generator -----> Transaction API (api-service)
                                      |
                                      | 1. Validate request
                                      | 2. Persist transaction + outbox row (one DB transaction)
                                      v
                               PostgreSQL
                              /           \
                     transactions       outbox_events
                                          |
                                          | Outbox publisher (polls, claims, publishes)
                                          v
                                    Kafka topic
                                transactions.created   (3 partitions, key = accountId)
                                  /             \
                      group ledger-service   group fraud-service
                       (ledger-consumer)      (fraud-consumer)
                             |                    |
                             v                    v
                     ledger_entries +       fraud_results
                     accounts.balance

  Failed messages ---> transactions.created.DLT
  Metrics -----------> Prometheus ----------> Grafana
```

## Modules

| Module | Responsibility |
|---|---|
| `common-events` | The event contract (`TransactionCreatedEvent`) and topic names. Plain Java so producer and consumers agree on one definition. |
| `consumer-support` | Shared consumer failure policy: error classification, bounded retries, dead-letter publishing. |
| `api-service` | REST API, validation, idempotency, transactional outbox, outbox publisher. Owns the database schema (Flyway). |
| `ledger-consumer` | Consumer group `ledger-service`. Applies each transaction to the simulated ledger exactly once (idempotent). |
| `fraud-consumer` | Consumer group `fraud-service`. Evaluates simple, deterministic, educational fraud rules. |
| `load-generator` | Synthetic, rate-controlled workload generator for experiments. |
| `e2e-tests` | Runs the three real applications as processes against containers. |

## Transaction status lifecycle

```text
ACCEPTED ──(outbox event acked by Kafka)──► PENDING_PROCESSING ──(ledger)──► PROCESSED
                                                     │                  └──► REJECTED (insufficient funds)
                                                     └──(dead-lettered)──► PROCESSING_FAILED ──(replay)──► PROCESSED / REJECTED
```
Status updates are guarded so they never move backwards (for example, the publisher's update to
`PENDING_PROCESSING` is a no-op if the ledger already marked the transaction `PROCESSED`).

## Key properties

| Property | How | Decision record |
|---|---|---|
| No lost or ghost events | Transaction and outbox row in one DB transaction; publisher with `SKIP LOCKED` and a lease | [0003](decisions/0003-transactional-outbox.md) |
| At-least-once delivery, exactly-once effects | Effect + proof in one DB transaction, UNIQUE `transaction_id`, ack after commit | [0004](decisions/0004-idempotent-consumers.md) |
| Per-account ordering | Key = `accountId`, one thread per partition, blocking retries | [0002](decisions/0002-account-id-as-message-key.md), [0008](decisions/0008-blocking-retries-and-dead-letter-topic.md) |
| Independent consumers | Separate consumer groups with their own offsets | [0005](decisions/0005-separate-consumer-groups.md) |
| Failures are visible and recoverable | Classified retries, DLT with original bytes and diagnostics, replay runbook | [0008](decisions/0008-blocking-retries-and-dead-letter-topic.md) |
| Integrity enforced by the database | UNIQUE / CHECK / FK constraints, `NUMERIC(19,4)` | [0009](decisions/0009-shared-database-owned-by-api.md) |

## Deployment (local)

Docker Compose runs PostgreSQL, one Kafka broker (KRaft), a one-shot topic-creation job, the three applications,
kafka-exporter, Prometheus and Grafana. One broker means **no broker fault tolerance**
([0006](decisions/0006-single-broker-local-deployment.md), [0007](decisions/0007-moving-to-multiple-brokers.md)).
Measured behaviour and bottlenecks are in [experiments.md](experiments.md).
