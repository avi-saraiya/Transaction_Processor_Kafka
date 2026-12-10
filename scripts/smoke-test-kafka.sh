#!/usr/bin/env bash
# Checks the local stack: Kafka is reachable, the topics exist, a message round-trips,
# and PostgreSQL answers queries. Run after `docker compose up -d`.
set -euo pipefail
cd "$(dirname "$0")/.."

KT="docker compose exec -T kafka /opt/kafka/bin"
BS="kafka:29092"
# Dedicated topic so smoke messages never reach the real consumers of transactions.created.
TOPIC="smoke.test"
MARKER="smoke-$(date +%s)-$RANDOM"

echo "== 1. Broker API versions (connectivity)"
$KT/kafka-broker-api-versions.sh --bootstrap-server $BS | head -1

echo "== 2. Topics"
$KT/kafka-topics.sh --bootstrap-server $BS --create --if-not-exists --topic $TOPIC --partitions 1 --replication-factor 1
$KT/kafka-topics.sh --bootstrap-server $BS --list

echo "== 3. Produce a keyed test message (key=acct-smoke)"
echo "acct-smoke:{\"smokeTest\":\"${MARKER}\"}" | \
  $KT/kafka-console-producer.sh --bootstrap-server $BS --topic $TOPIC \
    --reader-property parse.key=true --reader-property key.separator=:

echo "== 4. Consume it back (fresh consumer group, reading from the beginning)"
OUT=$($KT/kafka-console-consumer.sh --bootstrap-server $BS --topic $TOPIC \
  --group "smoke-${MARKER}" --from-beginning --timeout-ms 15000 \
  --formatter-property print.key=true --formatter-property print.partition=true 2>/dev/null || true)
if echo "$OUT" | grep -q "$MARKER"; then
  echo "$OUT" | grep "$MARKER"
  echo "OK: message round-tripped"
else
  echo "FAIL: marker ${MARKER} was not consumed"
  exit 1
fi

echo "== 5. PostgreSQL"
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "select version()"'
echo "All smoke checks passed."
