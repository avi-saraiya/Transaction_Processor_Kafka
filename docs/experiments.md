# Performance and failure experiments

> Educational simulation, **synthetic data only**. Every number below was produced by
> `scripts/run-experiment.sh` and `scripts/experiment-report.sh` on the machine described under
> [Environment](#environment). Nothing was edited by hand. These are **single-machine, small-sample**
> measurements: they show *relative* behaviour and *where the bottlenecks are*, not production capacity.

## How to reproduce

```bash
mvn package -DskipTests && docker compose up -d --build
./scripts/run-experiment.sh env          # record the environment
./scripts/run-experiment.sh A            # baseline (3 repeats + saturation probe)
./scripts/run-experiment.sh B            # consumer scaling
./scripts/run-experiment.sh D            # consumer failure (SIGKILL)
./scripts/run-experiment.sh F            # duplicate delivery
./scripts/run-experiment.sh C --yes      # partitions. DELETES ALL DATA (clean environments)
./scripts/verify-ledger.sh               # global correctness invariants
```

## Method

**Workload.** `load-generator` (Java 21, virtual threads) sends synthetic `POST /api/v1/transactions`
requests on an **open-loop schedule**: request *i* is sent at `start + i/rate` whatever earlier responses
did, so a slow system cannot slow the generator down and hide latency (coordinated omission). Accounts
are spread round-robin over 300 synthetic accounts, about 30% debits of 1.00–100.99 (no overdrafts), with a
fixed random seed so the workload is reproducible.

**Measurement.** Each run's transactions share a prefix (`<run-id>-n`). Latency and throughput are
computed **in PostgreSQL from server-side commit timestamps**, not from client clocks:

| Metric | Definition |
|---|---|
| End-to-end latency | `ledger_entries.created_at − transactions.created_at` (API commit → ledger commit) |
| Outbox publish delay | `outbox_events.published_at − outbox_events.created_at` |
| Pipeline throughput | processed ÷ (last ledger commit − first API commit) |
| Drain throughput | processed ÷ (last ledger commit − first ledger commit) |
| Steady-state drain (B, C) | events committed **after the consumer group became stable** ÷ elapsed time since then |
| Max consumer lag | `max_over_time` of broker-side lag (kafka-exporter) over the run window |
| Ordering violations | accounts whose ledger apply order ≠ outbox publish order |

Correctness is checked after every experiment by `scripts/verify-ledger.sh`: one entry per transaction;
PROCESSED ⇔ has an entry; every balance = opening + credits − debits; no negative balances; one fraud
result per transaction.

**Measuring consumers in isolation (B, C).** Under live load the pipeline is limited by the outbox
publisher (see A), so adding consumers would show nothing. Experiments B and C therefore use a
**drain test**:
1. Stop the ledger.
2. Build a backlog of N events through the API, waiting until all are published to Kafka.
3. Start *k* ledger consumers.
4. Measure the drain rate **only after the group is stable** (all members joined, all partitions assigned).

Each ledger instance runs one listener thread (`LEDGER_CONCURRENCY=1`), so "instances" = "parallel consumers".

RESULTS_PLACEHOLDER
