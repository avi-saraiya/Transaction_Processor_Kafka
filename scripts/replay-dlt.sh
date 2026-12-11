#!/usr/bin/env bash
# Inspect and replay records in the dead-letter topic (transactions.created.DLT).
#
#   ./scripts/replay-dlt.sh list                          one line per DLT record
#   ./scripts/replay-dlt.sh show   <partition> <offset>   full headers and payload of one record
#   ./scripts/replay-dlt.sh replay <partition> <offset> [--yes]
#                                                         republish that record's ORIGINAL key and value
#                                                         to transactions.created
#
# Replay is deliberately ONE record at a time and asks for confirmation. Read
# docs/runbooks/dead-letter-replay.md first: fix the cause BEFORE replaying, or the record goes
# straight back to the DLT.
#
# Why replay is safe: every consumer group (ledger-service, fraud-service) receives the replayed
# record, and every consumer is idempotent. A group that already processed it skips it as a
# duplicate; the group that failed now processes it.
set -euo pipefail
cd "$(dirname "$0")/.."

BS="kafka:29092"
DLT="transactions.created.DLT"
TARGET="transactions.created"
KT="docker compose exec -T kafka /opt/kafka/bin"

usage() { sed -n '2,10p' "$0"; exit 1; }

cmd="${1:-}"
case "$cmd" in
  list)
    # Headers include a multi-line stack trace full of tabs and commas, so the console output uses
    # ASCII control characters as separators: RS (0x1e) between records, US (0x1f) between fields,
    # GS (0x1d) between headers. awk then splits on those, unaffected by newlines in the stack trace.
    $KT/kafka-console-consumer.sh --bootstrap-server $BS --topic $DLT --from-beginning --timeout-ms 8000 \
      --formatter-property print.partition=true --formatter-property print.offset=true \
      --formatter-property print.key=true --formatter-property print.headers=true \
      --formatter-property key.separator=$'\x1f' --formatter-property headers.separator=$'\x1d' \
      --formatter-property line.separator=$'\x1e' 2>/dev/null \
    | LC_ALL=C awk 'BEGIN { RS = "\x1e"; FS = "\x1f"; OFS = " | ";
                   print "DLT part | DLT offset | key | classification | failed group | original | error | value" }
           NF >= 5 {
             n = split($3, h, "\x1d"); cls = grp = err = orig = "?"; src_p = src_o = ""
             for (i = 1; i <= n; i++) {
               k = substr(h[i], 1, index(h[i], ":") - 1); v = substr(h[i], index(h[i], ":") + 1)
               if (k == "x-dlt-classification") cls = v
               else if (k == "kafka_dlt-original-consumer-group") grp = v
               else if (k == "x-dlt-error") { gsub(/[\r\n]+/, " ", v); err = substr(v, 1, 90) }
               else if (k == "x-dlt-original-partition") src_p = v
               else if (k == "x-dlt-original-offset") src_o = v
             }
             if (src_p != "") orig = "p" src_p "@" src_o
             sub(/^Partition:/, "", $1); sub(/^Offset:/, "", $2)
             print $1, $2, $4, cls, grp, orig, err, substr($5, 1, 100)
           }'
    ;;
  show)
    [[ $# -ge 3 ]] || usage
    $KT/kafka-console-consumer.sh --bootstrap-server $BS --topic $DLT --partition "$2" --offset "$3" \
      --max-messages 1 --timeout-ms 10000 \
      --formatter-property print.key=true --formatter-property print.headers=true \
      --formatter-property headers.separator=$'\n' 2>/dev/null
    ;;
  replay)
    [[ $# -ge 3 ]] || usage
    part="$2"; off="$3"; yes="${4:-}"
    # Default formatter output with print.key is "<key>\t<value>", which is exactly what the console
    # producer reads with parse.key=true (default separator: tab). The original key is kept, so the
    # record goes back to the same partition and per-account ordering still holds.
    record=$($KT/kafka-console-consumer.sh --bootstrap-server $BS --topic $DLT --partition "$part" \
      --offset "$off" --max-messages 1 --timeout-ms 10000 --formatter-property print.key=true 2>/dev/null)
    [[ -n "$record" ]] || { echo "No record at $DLT partition $part offset $off"; exit 1; }
    echo "About to republish to $TARGET:"
    echo "  key:   $(cut -f1 <<<"$record")"
    echo "  value: $(cut -f2- <<<"$record" | cut -c1-200)"
    if [[ "$yes" != "--yes" ]]; then
      read -r -p "Has the root cause been fixed, and is replay safe? [y/N] " answer
      [[ "$answer" == "y" || "$answer" == "Y" ]] || { echo "Aborted."; exit 1; }
    fi
    printf '%s\n' "$record" | $KT/kafka-console-producer.sh --bootstrap-server $BS --topic $TARGET \
      --reader-property parse.key=true
    echo "Replayed $DLT[$part@$off] -> $TARGET. Check the transaction status via the API."
    ;;
  *) usage ;;
esac
