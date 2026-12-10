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

## Status

Built milestone by milestone. Sections below are completed as each milestone lands.
