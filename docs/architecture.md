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
| `load-generator` | Synthetic workload generator for experiments. |

## Key properties

* **At-least-once delivery + idempotent consumers** gives "effectively once" side effects.
* **Per-account ordering**: events are keyed by `accountId`, so one account's events live in one partition.
* **Independent consumers**: separate consumer groups each get their own view of the topic.
