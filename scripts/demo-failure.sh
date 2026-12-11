#!/usr/bin/env bash
# Reproducible failure demos for the dashboards (Grafana: http://localhost:3000).
# Requires the full stack:  mvn package -DskipTests && docker compose up -d --build
#
#   ./scripts/demo-failure.sh poison        malformed records       → DLT panels (permanent, no retries)
#   ./scripts/demo-failure.sh db-lock       stuck DB row lock        → retries, then DLT (transient), PROCESSING_FAILED
#   ./scripts/demo-failure.sh ledger-down   ledger stopped 30s       → broker-side lag climbs, then drains
#   ./scripts/demo-failure.sh kafka-down    Kafka stopped 30s        → outbox backlog + publish failures, then drains
#
# Each scenario ends by querying Prometheus, so you can see the failure was recorded (not just that it happened).
set -euo pipefail
cd "$(dirname "$0")/.."

PROM="${PROMETHEUS_URL:-http://localhost:9090}"
API="${API_URL:-http://localhost:8080}/api/v1/transactions"
PSQL="docker compose exec -T postgres psql -U ${POSTGRES_USER:-ftp} -d ${POSTGRES_DB:-ftp} -tAc"

prom() { # prom '<promql>': print "labels = value" per series
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" | python3 -c '
import sys, json
for r in json.load(sys.stdin)["data"]["result"]:
    labels = ",".join(k + "=" + v for k, v in r["metric"].items() if k not in ("__name__", "instance", "job"))
    print("    %s = %g" % (labels or "value", float(r["value"][1])))'
}
post() { # post <txnId> <account> <type> <amount>
  curl -s -o /dev/null -w "%{http_code}" -X POST "$API" -H 'Content-Type: application/json' -d \
    "{\"transactionId\":\"$1\",\"idempotencyKey\":\"k-$1\",\"accountId\":\"$2\",\"type\":\"$3\",\"amount\":$4,\"currency\":\"CAD\",\"merchant\":\"Demo\",\"occurredAt\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}"
}
status() { curl -s "$API/$1" | grep -oE '"status":"[A-Z_]+"' | cut -d'"' -f4; }

case "${1:-}" in
  poison)
    echo "Publishing 5 malformed records to transactions.created ..."
    for i in 1 2 3 4 5; do printf 'acct-2990\t{not valid json %s\n' "$i"; done | docker compose exec -T kafka \
      /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic transactions.created \
      --reader-property parse.key=true
    echo "Watch: 'Dead-lettered records' (classification=permanent), 'DLT topic size'. Waiting 15s ..."
    sleep 15
    echo "Dead letters in the last 5m (each record: one per consumer group):"; prom 'sum by (application, classification) (increase(consumer_dead_letters_total[5m]))'
    echo "Retries in the last 5m (poison adds NONE: permanent failures are never retried; any shown come from other scenarios in the window):"; prom 'sum by (application) (increase(consumer_retries_total[5m]))'
    ;;

  db-lock)
    account="acct-2991"; txn="demo-lock-$(date +%s)"
    echo "A stuck session holds $account's row lock for 40s (the ledger's lock_timeout is 2s) ..."
    ($PSQL "BEGIN; SELECT 1 FROM accounts WHERE account_id='$account' FOR NO KEY UPDATE; SELECT pg_sleep(40); COMMIT;" >/dev/null 2>&1 &)
    sleep 2
    echo "POST $txn → HTTP $(post "$txn" "$account" CREDIT 10.00)"
    echo "Watch: 'Retries (transient failures)', then 'Dead-lettered records' (classification=transient). Waiting 30s ..."
    sleep 30
    echo "Transaction status: $(status "$txn")   (expected PROCESSING_FAILED; replay with scripts/replay-dlt.sh)"
    echo "Retries in the last 5m:"; prom 'sum by (application) (increase(consumer_retries_total[5m]))'
    echo "Dead letters in the last 5m:"; prom 'sum by (application, classification) (increase(consumer_dead_letters_total[5m]))'
    ;;

  ledger-down)
    echo "Stopping ledger-consumer and sending traffic ..."
    docker compose stop ledger-consumer >/dev/null 2>&1
    ./scripts/generate-transactions.sh 200 10 >/dev/null 2>&1 &
    pid=$!; sleep 30
    echo "Watch: 'Consumer lag (broker side)'. ledger-service rises, fraud-service stays near 0."
    echo "Lag now:"; prom 'sum by (consumergroup) (kafka_consumergroup_lag{topic="transactions.created"})'
    echo "Starting ledger-consumer ..."; docker compose start ledger-consumer >/dev/null 2>&1
    wait "$pid" || true; sleep 25
    echo "Lag after recovery (expected 0):"; prom 'sum by (consumergroup) (kafka_consumergroup_lag{topic="transactions.created"})'
    # Not a metric: counters reset when the ledger restarts, so "duplicates = 0" would prove nothing.
    echo "Ledger entries vs distinct transactions (must be equal: nothing applied twice):"
    echo "    $($PSQL "select count(*) || ' entries / ' || count(distinct transaction_id) || ' distinct transactions' from ledger_entries")"
    ;;

  kafka-down)
    echo "Stopping Kafka for 30s while traffic flows ..."
    ./scripts/generate-transactions.sh 300 10 >/dev/null 2>&1 &
    pid=$!
    sleep 3; docker compose stop kafka >/dev/null 2>&1; sleep 30
    echo "Watch: 'Outbox backlog', 'Oldest unpublished event age', 'Publish rate and failures'. The API keeps accepting."
    echo "Outbox backlog now:"; prom 'sum(outbox_events_pending)'
    echo "Publish failures so far (last 5m):"; prom 'sum(increase(outbox_publish_failures_total[5m]))'
    echo "Starting Kafka ..."; docker compose start kafka >/dev/null 2>&1
    wait "$pid" || true; sleep 30
    echo "Outbox backlog after recovery (expected 0):"; prom 'sum(outbox_events_pending)'
    ;;

  *)
    sed -n '2,11p' "$0"; exit 1 ;;
esac
