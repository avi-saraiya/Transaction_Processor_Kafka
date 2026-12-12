#!/usr/bin/env bash
# Measured results for one load-generator run, computed from SERVER-SIDE timestamps in PostgreSQL
# (plus lag/errors from Prometheus). Never edit these numbers by hand.
#
#   ./scripts/experiment-report.sh <run-id> [window-seconds-for-prometheus, default 300]
#
# Definitions (all per run):
#   end-to-end latency   = ledger_entries.created_at - transactions.created_at   (API commit → ledger commit)
#   publish delay        = outbox_events.published_at - outbox_events.created_at (outbox wait)
#   pipeline throughput  = processed / (last ledger commit - first API commit)
#   drain throughput     = processed / (last ledger commit - first ledger commit) (consumer-only speed)
set -euo pipefail
cd "$(dirname "$0")/.."
RUN="${1:?usage: experiment-report.sh <run-id> [window-seconds]}"
WINDOW="${2:-300}"
[[ "$RUN" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "invalid run id"; exit 1; }
PSQL="docker compose exec -T postgres psql -U ${POSTGRES_USER:-ftp} -d ${POSTGRES_DB:-ftp} -tA -F |"
PROM="${PROMETHEUS_URL:-http://localhost:9090}"

prom1() { # prom1 <promql> [text-if-no-series]: a single scalar from Prometheus
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" | python3 -c '
import sys, json
r = json.load(sys.stdin)["data"]["result"]
print("%g" % float(r[0]["value"][1]) if r else sys.argv[1])' "${2:-n/a}"
}

stats=$($PSQL -c "
with t as (select * from transactions where transaction_id like '${RUN}-%'),
     l as (select l.*, t.created_at as api_at from ledger_entries l join t using (transaction_id)),
     o as (select o.* from outbox_events o join t on o.aggregate_id = t.transaction_id),
     f as (select f.*, t.created_at as api_at from fraud_results f join t using (transaction_id))
select
  (select count(*) from t),
  (select count(*) from t where status = 'PROCESSED'),
  (select count(*) from t where status = 'REJECTED'),
  (select count(*) from t where status = 'PROCESSING_FAILED'),
  (select count(*) from t where status in ('ACCEPTED','PENDING_PROCESSING')),
  (select count(*) from f),
  (select round(extract(epoch from max(created_at) - min(created_at))::numeric, 2) from t),
  (select round((count(*) / nullif(extract(epoch from max(l.created_at) - min(l.api_at)), 0))::numeric, 1) from l),
  (select round((count(*) / nullif(extract(epoch from max(l.created_at) - min(l.created_at)), 0))::numeric, 1) from l),
  (select round((1000 * percentile_cont(0.50) within group (order by extract(epoch from l.created_at - l.api_at)))::numeric, 1) from l),
  (select round((1000 * percentile_cont(0.95) within group (order by extract(epoch from l.created_at - l.api_at)))::numeric, 1) from l),
  (select round((1000 * percentile_cont(0.99) within group (order by extract(epoch from l.created_at - l.api_at)))::numeric, 1) from l),
  (select round((1000 * max(extract(epoch from l.created_at - l.api_at)))::numeric, 1) from l),
  (select round((1000 * percentile_cont(0.95) within group (order by extract(epoch from o.published_at - o.created_at)))::numeric, 1) from o),
  (select round((1000 * percentile_cont(0.95) within group (order by extract(epoch from f.evaluated_at - f.api_at)))::numeric, 1) from f),
  (select count(distinct kafka_partition) from l)
")
# (Not "cmd | read": read in a pipeline runs in a subshell and the variables would be lost.)
IFS='|' read -r submitted processed rejected failed pending fraud submit_s pipe_tps drain_tps p50 p95 p99 pmax pub95 fraud95 parts <<< "$stats"

# Ordering: per account, the ledger's apply order (ledger_entry_id) should equal the outbox publish order
# (created_at, event_id). Counts accounts whose two orders differ.
order_violations=$($PSQL -c "
with x as (
  select l.account_id,
         row_number() over (partition by l.account_id order by l.ledger_entry_id) as applied_rank,
         row_number() over (partition by l.account_id order by o.created_at, o.event_id) as published_rank
    from ledger_entries l join outbox_events o on o.aggregate_id = l.transaction_id
   where l.transaction_id like '${RUN}-%')
select count(distinct account_id) from x where applied_rank <> published_rank")

lag_ledger=$(prom1 "max_over_time(sum(kafka_consumergroup_lag{consumergroup=\"ledger-service\",topic=\"transactions.created\"})[${WINDOW}s:5s])")
lag_fraud=$(prom1 "max_over_time(sum(kafka_consumergroup_lag{consumergroup=\"fraud-service\",topic=\"transactions.created\"})[${WINDOW}s:5s])")
dlt=$(prom1 "sum(increase(consumer_dead_letters_total[${WINDOW}s]))" "0 (no series)")
http5xx=$(prom1 "sum(increase(http_server_requests_seconds_count{application=\"api-service\",status=~\"5..\"}[${WINDOW}s]))" "0 (no series)")

cat <<OUT
Run ${RUN}
  submitted=${submitted} processed=${processed} rejected=${rejected} processing_failed=${failed} still_pending=${pending} fraud_results=${fraud}
  submit window:        ${submit_s} s
  pipeline throughput:  ${pipe_tps} tx/s   (first API commit → last ledger commit)
  drain throughput:     ${drain_tps} tx/s   (first → last ledger commit)
  end-to-end latency:   p50=${p50} ms  p95=${p95} ms  p99=${p99} ms  max=${pmax} ms  (API commit → ledger commit)
  outbox publish delay: p95=${pub95} ms
  fraud latency:        p95=${fraud95} ms (API commit → fraud result)
  partitions used:      ${parts}
  ordering violations:  ${order_violations} account(s) applied out of publish order
  max consumer lag (last ${WINDOW}s): ledger=${lag_ledger} fraud=${lag_fraud}
  errors (last ${WINDOW}s): dead_letters=${dlt} http_5xx=${http5xx}
OUT
