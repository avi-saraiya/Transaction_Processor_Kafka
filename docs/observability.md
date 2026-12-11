# Observability

> Educational simulation. Synthetic data only.

```bash
mvn package -DskipTests
docker compose up -d --build        # infrastructure + 3 apps + kafka-exporter + Prometheus + Grafana
./scripts/generate-transactions.sh  # some synthetic traffic
```

| Tool | URL | Notes |
|---|---|---|
| Grafana | http://localhost:3000 | Dashboard **Financial Transaction Platform** (home). Anonymous users can view. Admin: `admin` / `admin_local_dev_only` (local only) |
| Prometheus | http://localhost:9090 | Status → Targets should show 5 jobs **UP** |
| API metrics | http://localhost:8080/actuator/prometheus | Consumers: `docker compose exec ledger-consumer wget -qO- localhost:8081/actuator/prometheus` |

## Metrics

**Native** metrics come from Spring Boot, Micrometer or the Kafka client without any code of ours.
**Custom** metrics are registered in this project's code. No metric is labelled with a transaction or
account ID (high cardinality). Those IDs are in the structured logs instead.

| Guide requirement | Metric (Prometheus name) | Type | Native / custom |
|---|---|---|---|
| Transactions accepted | `transactions_requests_total{outcome="created"}` | counter | custom (`RequestMetrics`) |
| Validation failures | `transactions_requests_total{outcome="invalid"\|"malformed"}`, plus `conflict`, `unprocessable`, `replayed` | counter | custom |
| API request rate and latency | `http_server_requests_seconds_{count,bucket}` | histogram | native (Spring MVC), buckets enabled in config |
| Outbox pending count | `outbox_events_pending`, `outbox_oldest_pending_age_seconds`, `outbox_parked_rows` | gauges | custom (`OutboxPublisher`) |
| Outbox publish failures | `outbox_publish_failures_total`, `outbox_events_published_total`, `outbox_events_parked_total` | counters | custom |
| Events consumed | `ledger_events_total{outcome=applied\|rejected\|duplicate}`, `fraud_evaluations_total{decision}` | counters | custom |
| Processing duration | `ledger_processing_duration_seconds_bucket`, `fraud_processing_duration_seconds_bucket` | histograms | custom timers, buckets enabled in config |
| End-to-end-ish latency | `ledger_publish_to_apply_latency_seconds_bucket` (outbox send → ledger commit) | histogram | custom |
| Processing failures / retries | `consumer_retries_total{application}` | counter | custom (`consumer-support`) |
| Duplicate events detected | `ledger_events_total{outcome="duplicate"}`, `fraud_events_duplicate_total` | counters | custom |
| Dead-letter count | `consumer_dead_letters_total{classification}`, plus `kafka_topic_partition_current_offset{topic="transactions.created.DLT"}` | counter / gauge | custom / kafka-exporter |
| Consumer lag (broker side) | `kafka_consumergroup_lag{consumergroup,topic,partition}` | gauge | **kafka-exporter** (separate container) |
| Consumer lag (client side) | `kafka_consumer_fetch_manager_records_lag_max` | gauge | native (Kafka client via Micrometer) |
| JVM, HikariCP, Kafka client internals | `jvm_*`, `hikaricp_*`, `kafka_consumer_*`, `kafka_producer_*` | various | native |

Every metric carries `application=<service>` (common tag), so one dashboard covers all services and all replicas.

### Why two lag metrics?
- **Client-side** (`records-lag-max`) is reported *by the consumer*. When the consumer is down, which is
  exactly when lag matters most, the metric **disappears**.
- **Broker-side** (`kafka-exporter`) compares each group's committed offset with the partition's end
  offset, from outside. It keeps rising while a consumer is down. The `ledger-down` demo shows this.

### Why histograms instead of pre-computed percentiles?
A p95 computed inside each instance cannot be combined across replicas (averaging percentiles is
meaningless). Exporting **buckets** lets Prometheus compute `histogram_quantile(0.95, sum by (le) (...))`
over all instances.

## Dashboard panels
Overview stats (services up, accepted/s, outbox backlog, ledger lag, dead letters, parked rows), then:
1. **API**: request rate by outcome; POST latency p50/p95/p99; responses by status.
2. **Outbox**: backlog; oldest unpublished age; publish rate vs failures.
3. **Consumers**: throughput; lag (broker and client side); processing latency p95; publish → applied latency.
4. **Errors**: retries; dead letters by classification; DLT topic size.

The dashboard is provisioned from `monitoring/grafana/dashboards/transaction-platform.json` (read-only in the UI).

## Structured logs
In Docker the apps log **one JSON object per line** in Elastic Common Schema
(`LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs`). Consumers add MDC fields for every record they handle:
`transactionId`, `eventId`, `kafka.partition`, `kafka.offset`.

```bash
docker compose logs --no-log-prefix ledger-consumer | grep '"transactionId":"<id>"'
```
Run from the IDE or host, logs stay human-readable plain text.

## Reproducible failures
`./scripts/demo-failure.sh <scenario>`. Each scenario ends by querying Prometheus to show the failure was recorded.

| Scenario | What happens | Where to look |
|---|---|---|
| `poison` | 5 malformed records | Dead letters (permanent), DLT size. Retries unchanged |
| `db-lock` | Row locked 40s vs the 2s `lock_timeout` | Retries (4), then a dead letter (transient). Status `PROCESSING_FAILED` |
| `ledger-down` | Ledger stopped 30s under traffic | Broker-side lag: ledger-service rises, fraud-service stays 0, then drains |
| `kafka-down` | Kafka stopped 30s under traffic | Outbox backlog and age rise, publish failures, API keeps accepting, then drains |
