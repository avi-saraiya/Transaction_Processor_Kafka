# Financial Transaction Processing System

An **educational**, event-driven simulation of financial transaction processing built with
Java 21, Spring Boot, Apache Kafka and PostgreSQL.

> ⚠️ **Not a real payment processor.** Synthetic data only. No real money, accounts, card
> data or customer data. Not production-ready.

## What it demonstrates

* Kafka producers, topics, partitions, message keys, consumer groups and offsets
* Transactional outbox pattern (no dual-write between PostgreSQL and Kafka)
* Idempotent consumers (duplicate delivery never double-applies a ledger entry)
* Retries with backoff and a dead-letter topic
* Integration testing with Testcontainers
* Observability with Micrometer, Prometheus and Grafana
* Measured performance and failure experiments

See [docs/architecture.md](docs/architecture.md) for the architecture.

## Repository layout

```text
pom.xml              Maven multi-module parent (pins versions via Spring Boot parent)
common-events/       Shared event contract (plain Java records + topic names)
api-service/         REST API + transactional outbox + outbox publisher (owns DB schema)
ledger-consumer/     Consumer group "ledger-service": simulated account ledger
fraud-consumer/      Consumer group "fraud-service": educational fraud rules
load-generator/      Synthetic workload generator for experiments
scripts/             Topic creation, load and replay scripts
monitoring/          Prometheus and Grafana configuration
docs/                Architecture, decision records, experiments, interview notes
```

## Prerequisites

| Tool | Version used |
|---|---|
| Java (JDK) | 21 |
| Maven | 3.9+ |
| Docker + Docker Compose | Docker 29 / Compose v2+ (needed for local stack and Testcontainers) |

## Build

```bash
mvn verify                       # build all modules and run all tests
mvn -pl api-service -am verify   # build one application (and the modules it depends on)
```

## Local infrastructure (Docker Compose)

```bash
docker compose up -d          # PostgreSQL + Kafka (KRaft) + one-shot topic creation
docker compose ps -a          # postgres/kafka "healthy", kafka-init "exited (0)"
./scripts/smoke-test-kafka.sh # connectivity, produce/consume round-trip, psql check
docker compose down           # stop (data kept in named volumes)
docker compose down -v        # stop AND delete all local data
```

| Service | Host address | Notes |
|---|---|---|
| PostgreSQL 17.12 | `localhost:5433` (db/user `ftp`) | Host port 5433 avoids clashing with a local Postgres; set `POSTGRES_PORT` to change it |
| Kafka 4.2.2 (KRaft) | `localhost:9092` | Containers use `kafka:29092` |

> **Single broker = no broker fault tolerance.** Topics use replication factor 1. If the broker
> stops, Kafka is unavailable until it restarts. Multi-broker replication is out of scope.

### Kafka topics

| Topic | Partitions | Purpose |
|---|---|---|
| `transactions.created` | 3 | Accepted transaction events, keyed by `accountId` |
| `transactions.created.DLT` | 3 | Events that could not be processed after retries |

Topics are created by `scripts/create-topics.sh` (`--if-not-exists`, safe to re-run with
`docker compose up kafka-init`). Broker auto-creation of topics is disabled.

Manual Kafka commands:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic transactions.created
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic transactions.created --from-beginning --formatter-property print.key=true --formatter-property print.partition=true
```

## Status

Built milestone by milestone. Sections below are completed as each milestone lands.
