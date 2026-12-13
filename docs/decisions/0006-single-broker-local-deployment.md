# ADR 0006: The local deployment uses one Kafka broker

**Status:** Accepted

## Context
The project runs on one developer laptop (16 logical CPUs, 7 GiB RAM for WSL2) through Docker Compose, alongside
PostgreSQL, three applications, Prometheus and Grafana. The learning goals are Kafka's *programming model* (keys,
partitions, consumer groups, offsets, rebalances, at-least-once delivery) and correctness under consumer and
application failures.

## Decision
Run a **single Kafka 4.2.2 broker in KRaft mode** (one node acting as both broker and controller). Topics use
replication factor 1. Producer settings (`acks=all`, idempotence) are still the ones a real cluster would use.
Broker-failure experiments (guide experiment E) are **not run**, and no broker fault-tolerance is claimed.

## Alternatives considered
| Alternative | Why not |
|---|---|
| 3-broker cluster in Compose | Possible, but triples Kafka's memory and CPU on an already shared laptop, and would distort the performance experiments. Out of scope by agreement. |
| Managed Kafka (Confluent Cloud, MSK) | Needs a cloud account and network access; not reproducible offline. |
| ZooKeeper-based Kafka | Removed in Kafka 4.x; KRaft is the current architecture. |

## Consequences
- Simple, fast and reproducible: `docker compose up -d` gives a working cluster with explicit topic creation (auto-create is off).
- Every consumer-side behaviour can be demonstrated: rebalances, lag, crash recovery, DLT, duplicates (M4–M9).
- Producer-side outage handling is demonstrable by stopping the whole broker (M3, M7, M8 `kafka-down`): the outbox buffers and resumes.

## Limitations
- **No replication:** each partition has one copy. If the broker stops, every topic is unavailable; if its volume is lost, the data is lost.
- `acks=all` and `min.insync.replicas` provide no real durability guarantee with one replica.
- Leader election, ISR shrinkage and under-replicated partitions cannot be observed.
- See ADR 0007 for what a multi-broker setup would change.
