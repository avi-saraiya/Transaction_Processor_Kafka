#!/usr/bin/env bash
# Simple synthetic traffic for demos and dashboards (NOT for performance measurement; see load-generator/).
#
#   ./scripts/generate-transactions.sh [count] [requests-per-second]      default: 200 at about 20/s
#
# The mix: ~85% valid CREDIT/DEBIT over 50 synthetic accounts, ~5% client retries (same key, so an
# idempotent replay), ~5% invalid requests (400), ~5% overdrafts (REJECTED by the ledger).
# Synthetic data only.
set -euo pipefail

COUNT="${1:-200}"
RATE="${2:-20}"
API="${API_URL:-http://localhost:8080}/api/v1/transactions"
RUN="gen-$(date +%s)"
DELAY=$(awk "BEGIN { print 1 / $RATE }")

post() {
  curl -s -o /dev/null -w "%{http_code}\n" -X POST "$API" -H 'Content-Type: application/json' -d "$1"
}

declare -A codes=()
for i in $(seq 1 "$COUNT"); do
  account="acct-$((2000 + RANDOM % 50))"
  txn="$RUN-$i"
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  roll=$((RANDOM % 100))
  if (( roll < 5 )); then
    body="{\"transactionId\":\"$txn\",\"idempotencyKey\":\"k-$txn\",\"accountId\":\"$account\",\"type\":\"DEBIT\",\"amount\":-1,\"currency\":\"USD\",\"occurredAt\":\"$now\"}"
  elif (( roll < 10 )); then
    body="{\"transactionId\":\"$txn\",\"idempotencyKey\":\"k-$txn\",\"accountId\":\"$account\",\"type\":\"DEBIT\",\"amount\":999999.00,\"currency\":\"CAD\",\"merchant\":\"Overdraft Test\",\"occurredAt\":\"$now\"}"
  else
    type=$([ $((RANDOM % 3)) -eq 0 ] && echo DEBIT || echo CREDIT)
    amount="$((RANDOM % 200 + 1)).$((RANDOM % 90 + 10))"
    body="{\"transactionId\":\"$txn\",\"idempotencyKey\":\"k-$txn\",\"accountId\":\"$account\",\"type\":\"$type\",\"amount\":$amount,\"currency\":\"CAD\",\"merchant\":\"Synthetic Shop\",\"occurredAt\":\"$now\"}"
  fi
  code=$(post "$body"); codes[$code]=$(( ${codes[$code]:-0} + 1 ))
  if (( roll >= 95 )); then  # client retry of the same request
    code=$(post "$body"); codes[$code]=$(( ${codes[$code]:-0} + 1 ))
  fi
  sleep "$DELAY"
done

echo "Sent run '$RUN'. HTTP status counts:"
for c in "${!codes[@]}"; do echo "  $c: ${codes[$c]}"; done
