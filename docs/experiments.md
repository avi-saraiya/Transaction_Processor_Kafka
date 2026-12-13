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
./scripts/run-experiment.sh C            # partitions: throwaway Compose projects; main stack stopped, not deleted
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

## Environment

Output of `./scripts/run-experiment.sh env`. All experiments ran on 2026-12-13, one after another, on this machine:

```
date:      2026-12-13T22:10Z
git:       8f73710
cpu:       16 logical CPUs (12th Gen Intel(R) Core(TM) i5-1240P)
memory:    7 GiB total, 4 GiB available
os:        Linux 6.18.58.1-microsoft-standard-WSL2 (WSL2)
docker:    29.8.1
java:      java version "21.0.4" 2024-07-16 LTS
images:    apache/kafka:4.2.2 danielqsj/kafka-exporter:v1.9.0 ftp/api-service:local ftp/fraud-consumer:local
           ftp/ledger-consumer:local grafana/grafana:13.3.3 postgres:17.12-alpine prom/prometheus:v3.5.5
partitions: PartitionCount: 3
```

Everything (load generator, API, Kafka, PostgreSQL, both consumers, Prometheus, Grafana) shares one laptop
running WSL2. Another unrelated stack was running on the same Docker host. A single broker means replication factor 1.
The main database already held about 200,000 earlier synthetic transactions when A started. It held 335,387
ledger entries by the time F ran.

## Summary

| Experiment | Configuration | Throughput | p95 latency (end-to-end) | Errors | Observation |
|---|---|---|---|---|---|
| Baseline (A) | 3 partitions, 1 instance × 3 threads, 200 tx/s offered | 201.1 / 198.8 tx/s (warm runs 2, 3) | 154.1 / 121.1 ms | 0 | Keeps up with 200 tx/s. Cold run 1: p95 5518.8 ms. Ceiling ≈ 277 tx/s, limited by the outbox publisher |
| More consumers (B) | 3 partitions, 1 → 2 → 3 → 4 instances × 1 thread (drain) | 316.0 → 402.8 → 363.5 → 349.7 tx/s | n/a (backlog test) | 0 | +27% from 1 → 2, then **no gain**: shared PostgreSQL commit cost. The 4th instance got no partition |
| More partitions (C) | 3 vs 6 partitions, 2 instances × 3 threads (drain, fresh env) | 720.0 vs 684.4 tx/s | n/a (backlog test) | 0 | **No gain** from 6 partitions; same DB bottleneck. 0 ordering violations in both |
| Consumer failure (D) | 3 partitions, 2 instances × 1 thread, SIGKILL one | 87.9 tx/s (100 offered) | 43682.6 ms | 0 | Survivor took all 3 partitions after the session timeout. 6000/6000 processed, no duplicates or losses |
| Duplicate delivery (F) | 1000 processed events produced again | n/a | n/a | 0 | Ledger entries and balance sum unchanged; +1000 duplicates counted by each consumer |
| Broker failure (E) | — | — | — | — | **Not run.** One broker cannot demonstrate broker-failure tolerance |

Each B and C configuration was run **once**, and A was run three times. Treat the differences in B and C as indicative
only: the 1 → 2 step is large, but the differences between 2, 3 and 4 instances (≈ ±15%) could be noise.

## A: Baseline throughput

6000 transactions offered at 200/s over 300 accounts; 1 ledger instance with 3 listener threads.

| Run | Accepted | Processed | Pipeline throughput | E2E p50 | E2E p95 | E2E p99 | Outbox delay p95 | HTTP p50 / p95 | DLT / 5xx |
|---|---|---|---|---|---|---|---|---|---|
| r1 (cold) | 6000 | 6000 | 191.6 tx/s | 4070.6 ms | 5518.8 ms | 5572.3 ms | 5593.4 ms | 12.4 / 74.9 ms | 0 / 0 |
| r2 | 6000 | 6000 | 201.1 tx/s | 44.6 ms | 154.1 ms | 338.9 ms | 183.5 ms | 7.6 / 12.6 ms | 0 / 0 |
| r3 | 6000 | 6000 | 198.8 tx/s | 35.5 ms | 121.1 ms | 549.6 ms | 140.2 ms | 6.6 / 13.3 ms | 0 / 0 |

Max broker-side consumer lag (ledger / fraud): r1 and r2 78 / 262, r3 18 / 18. Ordering violations: 0 in every run.

**Saturation probe:** 10,000 transactions offered at 2000/s (`--max-in-flight=128`). The generator only achieved
1086.3/s (9942 late starts): with 128 requests in flight and an HTTP p50 of 99.3 ms, the API itself became the limit.
All 10,000 were accepted and processed, at a pipeline throughput of **276.7 tx/s**. End-to-end p50 was 17096.7 ms
and p95 was 25775.6 ms, and the outbox delay p95 (25865.0 ms) was the same size: **the backlog built up in the outbox
table, not in Kafka**. Max consumer lag stayed at 100 (ledger and fraud), so the consumers kept up with what was published.

**Observations**
- At 200 tx/s the system keeps up: throughput equals the offered rate, and warm p95 is 121–154 ms from API commit to ledger commit.
- Run 1 ran straight after the containers started. The outbox publisher fell about 5 s behind (JIT warm-up, connection
  pools, first metadata fetches) and then caught up. **Warm-up has to be excluded or reported separately**, or a single
  run can be off by two orders of magnitude.
- The tail (p99 339–550 ms against p95 121–154 ms) comes mostly from the outbox polling and batching. The outbox delay
  p95 is about the same as the end-to-end p95, so the consumer adds only a few milliseconds.
- **Bottleneck:** the outbox publisher, with about 277 tx/s sustained on this machine. A sustained offered rate above
  that grows the outbox backlog without bound. The API still accepts requests (by design, it is decoupled from Kafka),
  but latency grows with the backlog.

## B: Consumer scaling (drain test)

20,000-event backlog built with the ledger stopped (offered at 800/s), then drained by *k* instances × 1 thread.

| Instances | Steady-state drain | Drain (first → last commit) | % of backlog after stable | Partitions owned |
|---|---|---|---|---|
| 1 | 316.0 tx/s | 306.0 tx/s | 98% | 3 / 3 by one consumer |
| 2 | 402.8 tx/s | 385.8 tx/s | 98% | 3 / 3 split 2 + 1 |
| 3 | 363.5 tx/s | 347.6 tx/s | 98% | 1 + 1 + 1 |
| 4 | 349.7 tx/s | 331.1 tx/s | 98% | 1 + 1 + 1, **one idle** |

The backlog split by partition was the same every time (same seed and keys): p0=7140, p1=6729, p2=6131.
Errors: 0 dead letters and 0 HTTP 5xx in every run. Ordering violations: 0.

**Why more consumers than partitions don't help.** Within one consumer group, Kafka assigns each partition to
**exactly one** consumer, which preserves per-key (per-account) ordering. With 3 partitions there are at most 3
units of parallel work. A 4th consumer joins the group, receives no partitions and idles; it is only a hot standby.
The `wait_group_stable` check showed this directly: 4 members, 3/3 partitions assigned.

**Why 3 consumers weren't faster than 2.** This is the more interesting result: the bottleneck is not Kafka. Every
ledger event is one PostgreSQL transaction (lock account, lock transaction row, insert entry, update balance, update
status, COMMIT), and each COMMIT waits for a WAL flush (fsync) to disk. All consumers share one database and one
WAL on a WSL2 virtual disk.

**Diagnostic (B-diag):** the same k=3 drain with `synchronous_commit = off` (COMMIT returns before the WAL is flushed;
**never acceptable for a real ledger**, because a crash can lose committed transactions; reverted straight after,
and confirmed `on`):

| k=3 | Steady-state drain | Outbox delay p95 (while building the backlog) |
|---|---|---|
| `synchronous_commit = on` (B) | 363.5 tx/s | 39464.6 ms |
| `synchronous_commit = off` (B-diag) | **830.1 tx/s** | **621.5 ms** |

Removing the fsync wait made the drain 2.3 times faster and the outbox backlog almost disappear. That confirms the shared bottleneck
is commit latency in PostgreSQL. A real fix would batch several events into one DB transaction, or use faster
storage, rather than turn durability off.

## C: Partition count

Each partition count ran in its **own fresh throwaway environment** (empty database and new topic), with the same
20,000-event drain test and 2 instances × 3 threads = 6 consumer threads.

| Partitions | Steady-state drain | Drain | Max ledger lag | Ordering violations | Per-partition events |
|---|---|---|---|---|---|
| 3 | 720.0 tx/s | 684.2 tx/s | 18500 | 0 | p0=7140 p1=6729 p2=6131 |
| 6 | 684.4 tx/s | 638.1 tx/s | 11471 | 0 | p0=3134 p1=3200 p2=2862 p3=4006 p4=3529 p5=3269 |

**Observations**
- With 3 partitions, 3 of the 6 threads were idle. With 6 partitions all 6 were busy, but throughput **did not
  improve** (720.0 against 684.4 tx/s, a single run each), which is consistent with the PostgreSQL commit bottleneck found in B.
  More partitions add Kafka parallelism, and that only helps if the consumer's downstream can absorb it.
- **Key → partition mapping changed.** The same keys spread differently across 6 partitions (the default partitioner
  hashes the key modulo the partition count). Per-account ordering still held (0 violations) **only because each
  environment started empty**. Adding partitions to a live topic would move accounts to new partitions while older
  events for the same account still sit unconsumed in the old one, and per-account ordering could break during
  the transition. That is why this experiment used throwaway environments and did not alter the real topic.
- C's absolute numbers are about twice B's on the main stack. The C databases were empty, while the main database held
  well over 200,000 transactions and ledger entries during B. Smaller tables and indexes are a likely cause, but **this was not
  measured**, so B and C should not be compared with each other: only within each experiment.

## D: Consumer failure

Two ledger instances × 1 thread. 6000 transactions at 100/s; one instance was SIGKILLed after about 15 s (no graceful
shutdown, so no LeaveGroup) and restarted about 75 s later, after the 45 s session timeout.

| Measurement | Value |
|---|---|
| Accepted / processed | 6000 / 6000 (0 rejected, 0 PROCESSING_FAILED) |
| Ledger lag 30 s after the kill | 1804 |
| Max ledger lag (run window) | 3134 |
| Ledger lag just before the restart | **0** (the survivor had already caught up) |
| End-to-end latency | p50 8411.7 ms, p95 43682.6 ms, max 49676.5 ms |
| Outbox delay p95 | 196.9 ms (the producer side was unaffected) |
| DLT / HTTP 5xx | 0 / 0 |
| Invariants (`verify-ledger.sh`) | all OK: one entry per transaction, balances reconcile |

Rebalance sequence from the ledger logs (oldest first): the survivor was assigned
`[transactions.created-0, -1, -2]` once the broker expired the dead member's session. When the killed instance came
back, the cooperative-sticky assignor revoked **only** `transactions.created-2` from the survivor and gave it to the
restarted instance. Partitions 0 and 1 were never paused.

**Observations**
- A crash (as opposed to a clean shutdown) leaves the dead member's partitions **unprocessed until the session
  timeout expires**. That gap appears directly as the p95/max latency of about 44–50 s and the lag of about 1800–3100. A
  clean shutdown sends LeaveGroup and triggers an immediate rebalance. Lowering `session.timeout.ms` shortens the
  gap but risks false evictions during GC pauses.
- Records the killed consumer had processed but whose offsets it had not yet committed **can** be delivered again to the
  new owner. (This run did not capture the duplicate counter, so how many were redelivered is not known. F measures
  redelivery directly.) The idempotent ledger (unique `transaction_id`, dedupe on an existing entry) absorbs them, and
  the invariant check confirms no ledger effect was duplicated or lost.

## E: Broker failure (not run)

The environment has **one** Kafka broker with replication factor 1. Stopping it makes every partition unavailable.
There is no leader election to observe, no in-sync replica policy to test, and data on the broker is at risk. Such a
setup **cannot demonstrate broker-failure tolerance**, and we make no such claim. What the single broker does show (M8
`demo-failure.sh kafka-down`): the API keeps accepting transactions, the outbox buffers them in PostgreSQL, and
publishing resumes when Kafka returns.

A real experiment would need 3 brokers, `replication.factor=3`, `min.insync.replicas=2` and `acks=all` (already the
producer default). Stopping one broker should then cause a leader election, with producers and consumers continuing.
Stopping two should make producers fail with `NotEnoughReplicas` instead of silently losing durability.

## F: Duplicate delivery

1000 transactions were processed normally. Then the same 1000 records (original key and payload) were read from the
topic and **produced again** with the console producer, which simulates a producer retry or an at-least-once redelivery.

| Measurement | Before | After |
|---|---|---|
| Ledger entries (whole DB) | 335387 | 335387 |
| Sum of all account balances | 16778137.0300 | 16778137.0300 |
| `ledger_events_total{outcome="duplicate"}` | — | **+1000** |
| `fraud_events_duplicate_total` | — | **+1000** |
| Fraud results for the run | — | 1000 for 1000 transactions |
| Invariants | — | all OK |

**Why at-least-once plus idempotent consumers.** Kafka (and the outbox) can deliver an event more than once: a
producer retry after a timeout whose write actually succeeded, a consumer crash between processing and committing
its offset (D), or a manual DLT replay. Exactly-once across Kafka **and** an external database would need
distributed transactions. Instead, each consumer makes processing **idempotent**, keyed on `transaction_id` with
a UNIQUE constraint as the final guard. A duplicate becomes a no-op that is **counted** (so duplicates are observable)
rather than a double debit. Never losing an event and never applying one twice together give the effective
exactly-once **outcome** that a ledger needs.

## Limitations

- **One machine, one run per configuration** (three runs for A). The load generator, all services and all
  infrastructure compete for the same 16 logical CPUs and one virtual disk. The numbers show relative behaviour and
  bottlenecks, not capacity.
- **WSL2 virtual-disk fsync** dominates the absolute numbers (B-diag). Different storage would give very different
  absolute values.
- **Warm-up is not excluded automatically.** A's first run shows the effect, so compare warm runs.
- **Prometheus lag windows overlap** between A's back-to-back runs (60 s window, about 33 s per run), so r1 and r2
  report the same maximum lag. Lag is also sampled every 5 s, so short spikes can be missed.
- **Drain tests (B, C) measure consumers only.** Under live load the outbox publisher (about 277 tx/s here) is the limit first.
- **Single broker, RF=1:** no durability or availability claims about Kafka (E).
- The end-to-end latency starts at the API's DB commit, not at the client's request. The HTTP time (p50 6.6–7.6 ms in
  the warm A runs) comes before it.
