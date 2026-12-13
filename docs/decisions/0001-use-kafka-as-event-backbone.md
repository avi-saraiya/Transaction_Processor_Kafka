# ADR 0001: Use Apache Kafka as the event backbone

**Status:** Accepted

## Context
An accepted transaction must reach several independent processes: the ledger (which applies it to a balance)
and fraud analysis (which scores it), and potentially analytics or notifications later. These processes must
be able to run at different speeds, be down or redeployed independently, and catch up afterwards. Events for
one account must be applied in order, and we want to be able to replay history after a bug fix.

## Decision
Use Apache Kafka (4.2.2, KRaft mode) with one topic, `transactions.created`, that every downstream service reads.
Each service is its own consumer group (ADR 0005), and events are keyed by `accountId` (ADR 0002).

## Alternatives considered
| Alternative | Why not |
|---|---|
| Direct synchronous calls (API → ledger → fraud) | Couples availability: if fraud is down, the API fails. Adding a consumer means changing the producer. |
| Traditional queue (RabbitMQ, SQS) | A message is removed once consumed, so a second independent reader needs its own queue and fan-out configuration. There is no replay of history from an offset. Ordering per key across competing consumers takes extra work. |
| PostgreSQL only (polling tables, `LISTEN/NOTIFY`) | Fine at this scale, but every consumer adds polling load on the primary database, and it doesn't teach the partitioned-log model this project is about. |
| Cloud-managed streams (Kinesis, Pub/Sub) | Not runnable locally without accounts or emulators, and they tie the project to one cloud vendor. |

## Consequences
- **Independent readers:** each consumer group keeps its own offsets, so ledger and fraud never block each other (verified in M5 and M8: fraud stopped, ledger unaffected).
- **Per-key ordering with parallelism:** partitions give ordering per account and parallelism across accounts.
- **Replayable:** the log is retained, so a consumer can be reset to an earlier offset, and the DLT replay re-produces records.
- **New operational surface:** brokers, topics, partition counts, consumer lag and rebalances must be understood and monitored (M8).
- Delivery is **at-least-once**, so consumers must be idempotent (ADR 0004).

## Limitations
- Kafka adds no value to the measured bottleneck: at the scale tested, throughput was limited by PostgreSQL commit latency, not Kafka (docs/experiments.md, B-diag).
- One broker locally means no replication (ADR 0006).
- There is no transaction spanning Kafka and PostgreSQL, which is why the outbox exists (ADR 0003).
