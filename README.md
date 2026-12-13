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
common-events/       Shared event contract: records, topic/header names, parser + validator
consumer-support/    Shared consumer failure policy: classification, retries, dead-letter topic
api-service/         REST API + transactional outbox + outbox publisher (owns DB schema)
ledger-consumer/     Consumer group "ledger-service": simulated account ledger
fraud-consumer/      Consumer group "fraud-service": educational fraud rules
load-generator/      Synthetic workload generator for experiments
e2e-tests/           End-to-end tests: the three real apps as processes + Testcontainers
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
mvn package -DskipTests          # runnable jars: <module>/target/<module>-0.1.0-SNAPSHOT-exec.jar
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
| api-service | `localhost:8080` | ledger/fraud consumers publish no host ports (scalable) |
| Prometheus v3.5.5 (LTS) | `localhost:9090` | |
| Grafana 13.3.3 | `localhost:3000` | |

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

## Transaction API (api-service)

```bash
docker compose up -d
mvn -pl api-service -am package -DskipTests
java -jar api-service/target/api-service-0.1.0-SNAPSHOT-exec.jar     # http://localhost:8080
```

**Create a transaction**

```bash
curl -i -X POST localhost:8080/api/v1/transactions -H 'Content-Type: application/json' -d '{
  "transactionId": "txn-100001",
  "idempotencyKey": "request-100001",
  "accountId": "acct-2001",
  "type": "DEBIT",
  "amount": 42.75,
  "currency": "CAD",
  "merchant": "Example Grocery",
  "occurredAt": "2026-12-10T15:00:00Z"
}'
```

| Response | When |
|---|---|
| `201 Created` + `Location` | New transaction accepted (status `ACCEPTED`) |
| `200 OK` + `Idempotent-Replayed: true` | Same idempotency key **and** same content: the original is returned, nothing new is created |
| `400 Bad Request` | Validation failed or malformed JSON (RFC 9457 problem detail with an `errors` array) |
| `409 Conflict` | Idempotency key reused with different content, or `transactionId` already used |
| `422 Unprocessable Content` | Well-formed, but the account does not exist or uses another currency |

**Read a transaction:** `curl localhost:8080/api/v1/transactions/txn-100001` (404 if unknown)

| Status | Meaning |
|---|---|
| `ACCEPTED` | Validated and stored. Nothing downstream has happened yet |
| `PENDING_PROCESSING` | Event published to Kafka, waiting for the ledger |
| `PROCESSED` | Applied to the account ledger |
| `REJECTED` | Ledger refused it for a business reason (e.g. insufficient funds) |
| `PROCESSING_FAILED` | Permanent technical failure (dead-lettered) |

Synthetic accounts `acct-1000` … `acct-2999` are seeded with 5,000.00 CAD each.

## Database schema (Flyway, owned by api-service)

| Table | Key constraints |
|---|---|
| `accounts` | PK `account_id`; `currency IN ('CAD')` |
| `transactions` | PK `transaction_id`; UNIQUE `idempotency_key`; FK → `accounts`; `amount > 0`; `type IN (DEBIT, CREDIT)`; valid `status` |
| `outbox_events` | PK `event_id`; partial index on unpublished rows |
| `ledger_entries` | UNIQUE `transaction_id` (applied at most once); FK → `transactions`, `accounts`; `amount > 0` |
| `accounts.balance` | `CHECK (balance >= 0)` |
| `fraud_results` | PK `transaction_id` (one result per transaction); score 0–100; decision `LOW_RISK`/`REVIEW`/`HIGH_RISK`; no FKs (fraud is independent) |

Money is `NUMERIC(19,4)` in SQL and `BigDecimal` in Java.

## Transactional outbox and event publishing

`POST` writes the transaction **and** an `outbox_events` row in one PostgreSQL transaction. A
scheduled publisher inside api-service then:

1. **claims** due rows with `FOR UPDATE SKIP LOCKED` and a 60s lease (safe with several instances),
2. **sends** each to `transactions.created` with key = `accountId` (`acks=all`, idempotent producer),
3. **records** the outcome: success sets `published_at` and moves the transaction to
   `PENDING_PROCESSING`; failure schedules a retry with exponential backoff (1s doubling to 60s).
   After 50 failed attempts the row is **parked** (kept, never deleted).

Delivery is **at-least-once**. A crash or timeout between the Kafka ack and the DB update causes
a re-publish with the same `eventId`, so consumers must be idempotent.

Event (`TransactionCreated`, schema version 1), with headers `eventId`, `eventType`, `schemaVersion`:

```json
{"eventId":"d7cacee6-...","eventType":"TransactionCreated","schemaVersion":1,
 "transactionId":"txn-100001","accountId":"acct-2001","type":"DEBIT","amount":42.75,
 "currency":"CAD","merchant":"Example Grocery","occurredAt":"2026-12-10T15:00:00Z",
 "publishedAt":"2026-12-10T15:00:01.123Z"}
```

Outbox operations:

```bash
# Backlog / parked rows
docker compose exec postgres psql -U ftp -d ftp -c \
  "select count(*) filter (where published_at is null and parked_at is null) pending,
          count(*) filter (where parked_at is not null) parked from outbox_events"
# Re-queue parked rows once the cause is fixed
docker compose exec postgres psql -U ftp -d ftp -c \
  "update outbox_events set parked_at = null, attempt_count = 0, next_attempt_at = now()
    where parked_at is not null"
# Metrics
curl localhost:8080/actuator/metrics/outbox.events.pending
```

## Ledger consumer (ledger-consumer)

```bash
java -jar ledger-consumer/target/ledger-consumer-0.1.0-SNAPSHOT-exec.jar   # http://localhost:8081/actuator/health
```

* Consumer group **`ledger-service`**, 3 listener threads (one per partition), manual acknowledgement.
* For each event, in **one** PostgreSQL transaction: lock the account, check the event against the stored
  transaction, skip it if already applied, otherwise insert a `ledger_entries` row, update the balance and
  mark the transaction `PROCESSED`. A debit that would make the balance negative is `REJECTED`.
* The Kafka offset is acknowledged **only after** the DB transaction commits. Redelivery is harmless.
* Metrics: `ledger.events{outcome=applied|rejected|duplicate}`, `ledger.processing.duration`.

```bash
# Consumer group position and lag
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group ledger-service
```

## Fraud consumer (fraud-consumer)

```bash
java -jar fraud-consumer/target/fraud-consumer-0.1.0-SNAPSHOT-exec.jar   # http://localhost:8082/actuator/health
```

> **Educational rules, not real fraud detection.** They exist to demonstrate an independent consumer.

* Consumer group **`fraud-service`**. It reads the same topic as the ledger, independently, with its own offsets.
* Deterministic, configurable rules (`fraud.rules.*` in `application.yml`):

| Rule | Fires when | Score |
|---|---|---|
| `LARGE_AMOUNT` | amount > 1,000.00 | +60 |
| `VELOCITY` | account already had ≥ 5 transactions in the 10 minutes before (event time) | +40 |
| `UNUSUAL_SIZE` | amount > 5 × account's average past amount (needs ≥ 3 past transactions) | +30 |

  Score (capped at 100) ≥ 70 → `HIGH_RISK`, ≥ 40 → `REVIEW`, otherwise `LOW_RISK`. The rules that fired are stored in `reason`.
* Results are advisory. They do **not** block the ledger (see design notes).
* Metrics: `fraud.evaluations{decision}`, `fraud.events.duplicate`, `fraud.processing.duration`.

## Retries and the dead-letter topic

Both consumers share one failure policy (`consumer-support`):

| Failure | Examples | Handling |
|---|---|---|
| **Business outcome** | insufficient funds | Stored as `REJECTED` and acknowledged. Not an error |
| **Transient** | DB connection lost, lock timeout, deadlock (by SQLSTATE `08xxx`, `40001`, `40P01`, `55P03`, `57014`, …), duplicate-key race | Retried **in place**: 0.5s, 1s, 2s, 4s; then dead-lettered |
| **Permanent** | malformed JSON, missing fields, unsupported `schemaVersion`, event contradicts stored transaction, constraint violation | Dead-lettered immediately, no retries |

Dead-lettered records go to `transactions.created.DLT` with the **original key and payload** plus diagnostic headers
(`x-dlt-classification`, `x-dlt-error`, `x-dlt-original-*`, Spring's `kafka_dlt-*` incl. stack trace and
consumer group). When the ledger dead-letters an event, the transaction becomes `PROCESSING_FAILED`.

```bash
./scripts/replay-dlt.sh list                       # what is in the DLT, which group failed, and why
./scripts/replay-dlt.sh show <partition> <offset>  # all headers of one record
./scripts/replay-dlt.sh replay <partition> <offset> # fix the cause first! asks for confirmation
```

Read the runbook first: [docs/runbooks/dead-letter-replay.md](docs/runbooks/dead-letter-replay.md).
Replay is safe because every consumer is idempotent.

Metrics: `consumer.retries`, `consumer.dead.letters{classification}`.

## Testing

```bash
mvn verify                                      # everything (~3.5 min, needs Docker)
mvn verify -DexcludedGroups=integration,e2e     # unit tests only (~30 s, no Docker)
mvn verify -Dgroups=integration                 # integration tests (Testcontainers)
mvn -pl e2e-tests -am verify -Dgroups=e2e       # end-to-end (~1 min): 3 real app processes + containers
```

The end-to-end suite runs the actual executable jars as separate processes against real PostgreSQL and Kafka.
It covers the full flow, client retries, overdraft rejection, a Kafka outage, a ledger `SIGKILL` and an API
`SIGKILL` with unpublished outbox rows. See [docs/testing.md](docs/testing.md) for the suite structure and the
full list of failure scenarios covered. CI: `.github/workflows/ci.yml` (unit job, then full job).

## Running the whole system with Docker Compose

```bash
mvn package -DskipTests              # builds the executable jars that the images copy
docker compose up -d --build         # Postgres, Kafka, topics, 3 apps, kafka-exporter, Prometheus, Grafana
./scripts/generate-transactions.sh   # synthetic traffic (mix of valid, retried, invalid, overdraft)
```

| | URL |
|---|---|
| API | http://localhost:8080/api/v1/transactions |
| Grafana dashboard | http://localhost:3000 (anonymous view) |
| Prometheus | http://localhost:9090 |

To run the apps from an IDE instead, start only the infrastructure: `docker compose up -d postgres kafka kafka-init`.

## Monitoring

Metrics via Micrometer → Prometheus → a provisioned Grafana dashboard covering API rate and latency, outbox
backlog, consumer throughput, consumer lag (broker side via kafka-exporter, and client side), processing
latency, retries and dead letters. In Docker, logs are structured JSON (ECS) with `transactionId` and
`eventId` fields. Reproducible failures: `./scripts/demo-failure.sh poison|db-lock|ledger-down|kafka-down`.
See [docs/observability.md](docs/observability.md) for the metric catalogue (native vs custom).

## Performance and failure experiments

A rate-controlled synthetic load generator (`load-generator`) plus `scripts/run-experiment.sh` reproduce the
experiments: baseline throughput, consumer scaling, partition count, consumer crash and duplicate delivery. Latency
and throughput are computed in PostgreSQL from server-side timestamps, and `scripts/verify-ledger.sh` checks the
ledger invariants after each one. Broker failure is **not** tested (single broker). Results, method and limitations
(single-machine, small-sample measurements) are in [docs/experiments.md](docs/experiments.md).

## Status

Built milestone by milestone. Sections below are completed as each milestone lands.
