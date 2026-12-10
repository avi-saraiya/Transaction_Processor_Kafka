#!/usr/bin/env bash
# Idempotently create the project's Kafka topics. Safe to run any number of times.
#
# Runs automatically via the `kafka-init` compose service. To run it again by hand:
#   docker compose up kafka-init
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-kafka:29092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
# One local broker means replication factor 1. A multi-broker cluster would use 3.
REPLICATION_FACTOR="${REPLICATION_FACTOR:-1}"
PARTITIONS="${PARTITIONS:-3}"

create_topic() {
  local topic="$1" partitions="$2"
  echo "Ensuring topic '${topic}' (partitions=${partitions}, rf=${REPLICATION_FACTOR})"
  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVERS}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor "${REPLICATION_FACTOR}"
}

# Main event topic, keyed by accountId. With 3 partitions, a group can run up to 3 consumers in parallel.
create_topic "transactions.created" "${PARTITIONS}"
# Dead-letter topic with the same partition count. Spring's DeadLetterPublishingRecoverer
# writes to the SAME partition number as the failed record by default.
create_topic "transactions.created.DLT" "${PARTITIONS}"

for t in transactions.created transactions.created.DLT; do
  "${KAFKA_BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP_SERVERS}" --describe --topic "$t"
done
