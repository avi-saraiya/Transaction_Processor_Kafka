# Runbook: investigating and replaying dead-lettered events

> Educational simulation. Synthetic data only.

A record lands in `transactions.created.DLT` when a consumer could not process it:

| `x-dlt-classification` | Meaning | Typical causes |
|---|---|---|
| `PERMANENT` | Never retried. Retrying could not help. | Malformed JSON, missing fields, unsupported `schemaVersion`, event contradicts the stored transaction, unknown transaction ("ghost" event), constraint violation (bug) |
| `TRANSIENT` | Retried with backoff (0.5s, 1s, 2s, 4s) and still failing | Database outage longer than the retry window, lock timeouts |

Business outcomes (for example insufficient funds → `REJECTED`) are **not** errors and never reach the DLT.

## 1. Detect

- Metric `consumer.dead.letters{classification}` rises. It is available on each consumer's `/actuator/metrics`.
- `ERROR ... Record DEAD-LETTERED classification=... partition=... offset=...` appears in the consumer log.
- For ledger failures, the transaction's status is `PROCESSING_FAILED`, and `statusReason` holds the classification and the error:
  `curl localhost:8080/api/v1/transactions/<id>`

## 2. Investigate

```bash
./scripts/replay-dlt.sh list                 # every DLT record: partition | offset | key | class, group, error | value
./scripts/replay-dlt.sh show <part> <offset> # all headers of one record
```

Key headers (Spring adds the `kafka_dlt-*` ones):

| Header | Use |
|---|---|
| `kafka_dlt-original-consumer-group` | **Which service failed**: `ledger-service` or `fraud-service` |
| `kafka_dlt-original-topic` / `-partition` / `-offset` | Where the record originally was |
| `kafka_dlt-exception-fqcn`, `kafka_dlt-exception-cause-fqcn`, `kafka_dlt-exception-message` | What went wrong |
| `kafka_dlt-exception-stacktrace` | Where it went wrong |
| `x-dlt-classification`, `x-dlt-failed-at` | Our classification and when it happened |

The record's **value is the original payload, byte for byte**, and its key is the original key.

## 3. Decide: fix first, then replay or discard

Ask these questions **before** replaying:

1. **Is the root cause fixed?** If not, the replay goes straight back to the DLT.
   - TRANSIENT: is the database or dependency healthy again?
   - PERMANENT, malformed payload: replaying the same bytes will fail again. Fix the producer. The bad record is evidence, not something to replay.
   - PERMANENT, "event contradicts stored transaction": investigate the data. Never "fix" it by editing the event.
2. **Is replay safe?** Yes, for this system:
   - The replayed record goes to `transactions.created`, so **every** consumer group receives it again.
   - Every consumer is idempotent. The ledger dedupes on `transactionId` and the fraud service on its primary key, so a group that already processed it records a duplicate and changes nothing.
   - The original key is kept, so the record returns to the same partition.
3. **Is ordering a concern?** The replayed record is processed *after* newer events for the same account. For the ledger this can change *which* transaction wins when funds are short. Accept that, or replay before the account has further activity.

Never bulk-replay the whole DLT blindly.

## 4. Replay one record

```bash
./scripts/replay-dlt.sh replay <partition> <offset>      # asks for confirmation
```

## 5. Verify

- The transaction status moves `PROCESSING_FAILED` → `PROCESSED` (or `REJECTED`).
- Exactly one ledger entry exists:
  `select count(*) from ledger_entries where transaction_id = '<id>'`
- The ledger metric `ledger.events{outcome=applied}` increments by 1. Other groups show a `duplicate`.

## 6. Housekeeping

DLT records are not deleted on replay. Kafka topics are append-only, so retention removes them
eventually (7 days by default). Keep a note of what was replayed and when.
