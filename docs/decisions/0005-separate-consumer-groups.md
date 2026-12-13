# ADR 0005: Ledger and fraud use separate consumer groups

**Status:** Accepted

## Context
Both the ledger and the fraud service need **every** event. Kafka delivers each partition to exactly one member
*within* a consumer group; different groups each read the whole topic with their own committed offsets.

## Decision
The ledger runs in group `ledger-service` and fraud in group `fraud-service`. They are separate deployables, with
separate offsets, failure handling and scaling. Fraud results are **advisory** (post-hoc screening): the ledger does
not wait for them.

## Alternatives considered
| Alternative | Why not |
|---|---|
| One group, both services as members | Kafka would *split* the partitions between them: each event would reach only one service. (This happened by accident in an M5 test, when a classpath config made the ledger join `fraud-service`.) |
| One application doing ledger and fraud | Couples their availability and deployment. A slow fraud rule would slow the ledger. |
| Fraud first, then forward to the ledger (a pipeline) | Makes the ledger depend on fraud's availability. A valid design for *pre-authorisation*, but not the learning goal here. |

## Consequences
- **Independent failure and recovery:** with fraud stopped, the ledger kept processing, and fraud caught up after a restart (M5 test, M8 `ledger-down` demo showing lag only for the stopped group).
- **Independent scaling:** each group's parallelism is capped by the partition count (ADR 0002).
- **New consumers need no producer change:** an analytics group could subscribe tomorrow.
- One DLT serves both groups; the `kafka_dlt-original-consumer-group` header records which group failed.

## Limitations
- **Fraud cannot block a transaction.** A `HIGH_RISK` transaction is still `PROCESSED` by the ledger (observed in M5). A real system would add a synchronous pre-authorisation check or a hold/reversal flow driven by fraud outcomes.
- A DLT replay re-delivers to *both* groups (harmless because of ADR 0004, but noisier than per-group DLTs).
