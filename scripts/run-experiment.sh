#!/usr/bin/env bash
# Reproducible performance and failure experiments (Milestone 9). SYNTHETIC DATA ONLY.
#
#   ./scripts/run-experiment.sh env   record the environment (hardware, versions) for docs/experiments.md
#   ./scripts/run-experiment.sh A     baseline: fixed workload through the full pipeline, repeated 3x
#   ./scripts/run-experiment.sh B     consumer scaling: drain a backlog with 1, 2, 3, 4 ledger instances (1 thread each)
#   ./scripts/run-experiment.sh B-diag  diagnostic: B with k=3 and synchronous_commit=off (reverted after)
#   ./scripts/run-experiment.sh C     partitions: 6 consumer threads on 3 vs 6 partitions (throwaway environments;
#                                     the main stack is stopped, not deleted)
#   ./scripts/run-experiment.sh D     consumer failure: SIGKILL one of two ledger instances mid-workload
#   ./scripts/run-experiment.sh F     duplicate delivery: re-publish 1000 already-processed events
#   (E, broker failure, needs a multi-broker cluster and is intentionally not implemented.)
#
# Prerequisites: mvn package -DskipTests && docker compose up -d --build
# All numbers come from scripts/experiment-report.sh (server-side timestamps) and Prometheus.
set -euo pipefail
cd "$(dirname "$0")/.."

LOADGEN="java -jar load-generator/target/load-generator-0.1.0-SNAPSHOT.jar"
PSQL="docker compose exec -T postgres psql -U ${POSTGRES_USER:-ftp} -d ${POSTGRES_DB:-ftp} -tAc"
PROM="${PROMETHEUS_URL:-http://localhost:9090}"
STAMP=$(date +%H%M%S)

log() { echo "[$(date +%T)] $*"; }
prom1() {
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" | python3 -c '
import sys, json
r = json.load(sys.stdin)["data"]["result"]
print("%g" % float(r[0]["value"][1]) if r else 0)'
}
count_where() { $PSQL "select count(*) from transactions where transaction_id like '$1-%' and $2"; }

wait_until_final() { # wait_until_final <run-id> <expected-count> [timeout-s]: all transactions reached a final status
  local run=$1 n=$2 timeout=${3:-300} start=$SECONDS
  until [[ "$(count_where "$run" "status in ('PROCESSED','REJECTED','PROCESSING_FAILED')")" == "$n" ]]; do
    (( SECONDS - start > timeout )) && { log "TIMEOUT waiting for $run"; return 1; }
    sleep 1
  done
}
wait_until_published() { # every outbox row of the run has been published to Kafka
  local run=$1 start=$SECONDS
  until [[ "$($PSQL "select count(*) from outbox_events where aggregate_id like '$run-%' and published_at is null")" == "0" ]]; do
    (( SECONDS - start > 300 )) && { log "TIMEOUT waiting for outbox"; return 1; }
    sleep 1
  done
}
wait_lag_zero() { # Prometheus broker-side lag for ledger-service back to 0 (or timeout)
  local start=$SECONDS
  until [[ "$(prom1 'sum(kafka_consumergroup_lag{consumergroup="ledger-service",topic="transactions.created"})')" == "0" ]]; do
    (( SECONDS - start > 120 )) && return 0
    sleep 2
  done
}
partition_count() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
    --describe --topic transactions.created 2>/dev/null | grep -o 'PartitionCount: [0-9]*' | grep -o '[0-9]*'
}
wait_group_stable() { # wait_group_stable <members>: group has exactly N members and ALL partitions assigned
  local want=$1 parts start=$SECONDS out members assigned
  parts=$(partition_count)
  while true; do
    out=$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
      --describe --group ledger-service --members 2>/dev/null | grep '^ledger-service ' || true)
    members=$(grep -c . <<<"$out" || true)
    assigned=$(awk '{s += $NF} END {print s + 0}' <<<"$out")
    [[ "$members" == "$want" && "$assigned" == "$parts" ]] && break
    (( SECONDS - start > 180 )) && { log "TIMEOUT: group has $members/$want members, $assigned/$parts partitions"; return 1; }
    sleep 2
  done
  log "ledger-service stable: $members members, $assigned/$parts partitions assigned"
}
ledger_scale() { # ledger_scale <instances> <threads-per-instance>: recreate, then wait until the group is stable
  log "ledger-consumer: $1 instance(s) x $2 thread(s)"
  LEDGER_CONCURRENCY=$2 docker compose up -d --no-deps --force-recreate --scale ledger-consumer="$1" \
    ledger-consumer >/dev/null 2>&1
  # Lesson from the first baseline attempt: generating load while the consumer is still starting and
  # joining the group measures START-UP, not steady state (p95 8.5s vs ~35ms).
  wait_group_stable $(( $1 * $2 ))
}
ledger_stop() { docker compose stop ledger-consumer >/dev/null 2>&1; }

drain_test() { # drain_test <label> <instances> <threads> <backlog>
  local label=$1 k=$2 threads=$3 backlog=$4
  local run="exp${label}-${STAMP}-k${k}x${threads}"  # separate line: words of one `local` expand before any assignment
  ledger_stop
  log "building a backlog of $backlog events with the ledger stopped (run $run)"
  $LOADGEN --count="$backlog" --rate=800 --max-in-flight=64 --accounts=300 --run-id="$run" | grep -E "^RESULT"
  wait_until_published "$run"
  log "backlog published; starting the ledger"
  ledger_scale "$k" "$threads"
  # Steady-state measurement starts HERE, once every instance has joined and every partition is
  # assigned (database clock, same as ledger_entries.created_at). Lesson from the first run of this
  # experiment: instances join one by one over 10-20s, and a small backlog was mostly drained by
  # the FIRST instance before the others had partitions, so scaling looked like zero.
  local stable_at; stable_at=$($PSQL "select now()")
  wait_until_final "$run" "$backlog" 900
  wait_lag_zero
  ./scripts/experiment-report.sh "$run" 300
  $PSQL "select '  steady-state drain:  ' || round((count(*) / nullif(extract(epoch from max(created_at) - '$stable_at'::timestamptz), 0))::numeric, 1)
                 || ' tx/s over ' || count(*) || ' events committed after the group was stable ('
                 || round(100.0 * count(*) / $backlog, 0) || '% of the backlog)'
           from ledger_entries where transaction_id like '$run-%' and created_at >= '$stable_at'::timestamptz"
  $PSQL "select '  per-partition events: ' || string_agg('p' || kafka_partition || '=' || n, ' ' order by kafka_partition)
           from (select kafka_partition, count(*) n from ledger_entries where transaction_id like '$run-%'
                 group by kafka_partition) x"
}

case "${1:-}" in
  env)
    echo "date:      $(date -u +%Y-%m-%dT%H:%MZ)"
    echo "git:       $(git rev-parse --short HEAD)"
    echo "cpu:       $(nproc) logical CPUs ($(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs))"
    echo "memory:    $(free -g | awk '/Mem:/ {print $2 " GiB total, " $7 " GiB available"}')"
    echo "os:        $(uname -sr) ($(grep -q microsoft /proc/version && echo WSL2 || echo native))"
    echo "docker:    $(docker version --format '{{.Server.Version}}')"
    echo "java:      $(java -version 2>&1 | head -1)"
    echo "images:    $(docker compose config --images | sort | tr '\n' ' ')"
    echo "partitions: $(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic transactions.created 2>/dev/null | grep -o 'PartitionCount: [0-9]*')"
    ;;

  A)
    ledger_scale 1 3
    for i in 1 2 3; do
      run="expA-${STAMP}-r$i"
      log "baseline run $i/3: 6000 transactions at 200/s, 300 accounts (1 ledger instance x 3 threads)"
      $LOADGEN --count=6000 --rate=200 --accounts=300 --run-id="$run" | grep -E "^(RESULT|HTTP latency)"
      wait_until_final "$run" 6000
      wait_lag_zero
      ./scripts/experiment-report.sh "$run" 60
    done
    run="expA-${STAMP}-max"
    log "saturation probe: 10000 transactions offered at 2000/s"
    $LOADGEN --count=10000 --rate=2000 --max-in-flight=128 --accounts=300 --run-id="$run" | grep -E "^(RESULT|HTTP latency|Done)"
    wait_until_final "$run" 10000 600
    wait_lag_zero
    ./scripts/experiment-report.sh "$run" 90
    ./scripts/verify-ledger.sh
    ;;

  B)
    for k in 1 2 3 4; do
      drain_test B "$k" 1 20000
    done
    ledger_scale 1 3
    ./scripts/verify-ledger.sh
    ;;

  B-diag)
    # DIAGNOSTIC ONLY: is the shared bottleneck PostgreSQL's commit (WAL flush) latency?
    # synchronous_commit=off lets COMMIT return before the WAL reaches disk, which can lose recently
    # committed transactions in a crash. NEVER acceptable for a real ledger. Reverted below.
    $PSQL "ALTER SYSTEM SET synchronous_commit = off" >/dev/null; $PSQL "SELECT pg_reload_conf()" >/dev/null
    log "synchronous_commit = $($PSQL 'show synchronous_commit') (diagnostic)"
    trap '$PSQL "ALTER SYSTEM RESET synchronous_commit" >/dev/null; $PSQL "SELECT pg_reload_conf()" >/dev/null' EXIT
    drain_test B-diag-async 3 1 20000
    $PSQL "ALTER SYSTEM RESET synchronous_commit" >/dev/null; $PSQL "SELECT pg_reload_conf()" >/dev/null
    trap - EXIT
    log "synchronous_commit restored to: $($PSQL 'show synchronous_commit')"
    ledger_scale 1 3
    ;;

  C)
    # A "clean test environment" WITHOUT touching the main stack's data: the main project is only
    # STOPPED, each partition count gets a throwaway Compose project with its own fresh volumes,
    # and only those throwaway volumes are removed afterwards.
    log "stopping (not removing) the main stack"
    docker compose stop >/dev/null 2>&1
    # Lesson: an interrupted run once left a throwaway project behind (crash-looping exporter, orphan
    # volumes) and the main stack stopped. Whatever happens, remove the throwaway project and restart main.
    cleanup_c() {
      if [[ -n "${COMPOSE_PROJECT_NAME:-}" ]]; then
        log "cleanup: removing throwaway environment '$COMPOSE_PROJECT_NAME'"
        docker compose down -v >/dev/null 2>&1 || true
        unset COMPOSE_PROJECT_NAME
      fi
      log "cleanup: restarting the main stack (data intact)"
      docker compose start >/dev/null 2>&1 || true
    }
    trap cleanup_c EXIT
    for parts in 3 6; do
      export COMPOSE_PROJECT_NAME="ftp-expc-p${parts}"
      log "fresh throwaway environment '$COMPOSE_PROJECT_NAME' with $parts partitions"
      TOPIC_PARTITIONS=$parts docker compose up -d >/dev/null 2>&1
      until docker compose ps api-service 2>/dev/null | grep -q healthy; do sleep 2; done
      sleep 15  # let Prometheus discover targets and kafka-exporter see the new topic
      log "topic: $(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic transactions.created 2>/dev/null | grep -o 'PartitionCount: [0-9]*')"
      drain_test "C-p${parts}" 2 3 20000
      ./scripts/verify-ledger.sh || true
      log "removing throwaway environment '$COMPOSE_PROJECT_NAME' (its own volumes only)"
      docker compose down -v >/dev/null 2>&1
      unset COMPOSE_PROJECT_NAME
    done
    trap - EXIT
    log "restarting the main stack (data intact)"
    docker compose start >/dev/null 2>&1
    until docker compose ps api-service 2>/dev/null | grep -q healthy; do sleep 2; done
    ;;

  D)
    ledger_scale 2 1
    run="expD-${STAMP}"
    log "workload: 6000 transactions at 100/s; one ledger instance is SIGKILLed after ~15s"
    $LOADGEN --count=6000 --rate=100 --accounts=300 --run-id="$run" > /tmp/expD-$$.log 2>&1 &
    gen=$!
    sleep 15
    victim=$(docker compose ps -q ledger-consumer | head -1)
    log "SIGKILL ledger container ${victim:0:12} (no graceful shutdown, no LeaveGroup)"
    docker kill -s KILL "$victim" >/dev/null
    sleep 30
    log "lag 30s after the kill: $(prom1 'sum(kafka_consumergroup_lag{consumergroup="ledger-service",topic="transactions.created"})')"
    wait "$gen" || true
    grep -E "^RESULT" /tmp/expD-$$.log; rm -f /tmp/expD-$$.log
    # Restart well AFTER the 45s session timeout (~75s after the kill). Lesson: in the first run the
    # restart coincided with the timeout, so it was unclear WHO recovered the partition: the survivor
    # (via rebalance) or the restarted instance.
    sleep 30
    log "lag just before restarting the killed instance: $(prom1 'sum(kafka_consumergroup_lag{consumergroup="ledger-service",topic="transactions.created"})')"
    log "restarting the killed instance"
    docker start "$victim" >/dev/null
    wait_until_final "$run" 6000 600
    wait_lag_zero
    ./scripts/experiment-report.sh "$run" 120
    docker compose logs --no-log-prefix ledger-consumer 2>/dev/null | grep -oE '"message":"[^"]*(partitions revoked|partitions assigned|Revoke previously)[^"]*' | sed 's/"message":"/    /' | tail -8 || true
    ledger_scale 1 3
    ./scripts/verify-ledger.sh
    ;;

  F)
    ledger_scale 1 3
    run="expF-${STAMP}"
    log "1000 transactions processed normally first"
    $LOADGEN --count=1000 --rate=200 --accounts=100 --run-id="$run" | grep -E "^RESULT"
    wait_until_final "$run" 1000
    sleep 10  # one more scrape so the counters before the replay are recorded
    entries_before=$($PSQL "select count(*) from ledger_entries")
    balances_before=$($PSQL "select sum(balance) from accounts")
    dup_ledger_before=$(prom1 'sum(ledger_events_total{outcome="duplicate"})')
    dup_fraud_before=$(prom1 'sum(fraud_events_duplicate_total)')
    log "re-publishing the same 1000 events (original key + payload) straight to Kafka"
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
      --topic transactions.created --from-beginning --timeout-ms 20000 --formatter-property print.key=true 2>/dev/null \
      | grep "\"transactionId\":\"$run-" > /tmp/expF-$$.txt || true
    log "found $(wc -l < /tmp/expF-$$.txt) events of $run on the topic; producing them again"
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 \
      --topic transactions.created --reader-property parse.key=true < /tmp/expF-$$.txt
    rm -f /tmp/expF-$$.txt
    start=$SECONDS
    until (( $(prom1 'sum(ledger_events_total{outcome="duplicate"})' | cut -d. -f1) - ${dup_ledger_before%.*} >= 1000 )) \
          || (( SECONDS - start > 120 )); do sleep 2; done
    sleep 6
    echo "Duplicate delivery results:"
    echo "  ledger entries:      before=$entries_before after=$($PSQL "select count(*) from ledger_entries")"
    echo "  sum of balances:     before=$balances_before after=$($PSQL "select sum(balance) from accounts")"
    echo "  ledger duplicates:   +$(python3 -c "print(int($(prom1 'sum(ledger_events_total{outcome="duplicate"})') - $dup_ledger_before))")"
    echo "  fraud duplicates:    +$(python3 -c "print(int($(prom1 'sum(fraud_events_duplicate_total)') - $dup_fraud_before))")"
    echo "  fraud results:       $($PSQL "select count(*) from fraud_results where transaction_id like '$run-%'") for 1000 transactions"
    ./scripts/verify-ledger.sh
    ;;

  *) sed -n '2,13p' "$0"; exit 1 ;;
esac
