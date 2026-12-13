# ADR 0007: What changes when moving to multiple brokers

**Status:** Proposed (not implemented). This records the intended design, not something that was built or tested.

## Context
ADR 0006 runs a single broker, which cannot survive a broker failure. Any real deployment, and the guide's
experiment E, needs replication across brokers.

## Decision (proposed)
| Area | Change |
|---|---|
| Cluster | At least **3 brokers**, ideally in separate failure domains (hosts or availability zones). A dedicated **3-node KRaft controller quorum** (it tolerates one controller failure). |
| Topics | `replication.factor=3` and `min.insync.replicas=2` for `transactions.created` and `transactions.created.DLT` (and for internal topics such as `__consumer_offsets`). Set `unclean.leader.election.enable=false` (the default), so an out-of-sync replica never becomes leader and loses acknowledged data. |
| Producer | Unchanged: `acks=all` and idempotence are already configured. With RF=3 and min ISR=2, a write is acknowledged only once 2 replicas have it. |
| Clients | `bootstrap.servers` lists several brokers, so start-up does not depend on any single one. |
| `scripts/create-topics.sh` | Already reads `REPLICATION_FACTOR`; it would be set to 3 and would also pass `min.insync.replicas`. |
| Operations | Monitor under-replicated and offline partitions, ISR shrink/expand rates and controller state. Plan rolling restarts one broker at a time. |
| Security | TLS between clients and brokers and between brokers, SASL authentication, ACLs per service (the ledger can read `transactions.created` and write the DLT, nothing else). |

## Expected behaviour (to be verified by experiment E)
- **One broker down:** partitions it led elect a new leader from the ISR within seconds. Producers and consumers retry and continue. With 2 of 3 replicas still in sync, writes keep succeeding.
- **Two brokers down:** ISR < `min.insync.replicas`, so producers get `NotEnoughReplicas` errors **instead of silently losing durability**. Our outbox would treat these as publish failures, back off and keep the events in PostgreSQL until the cluster recovers; the API would keep accepting.
- **Broker returns:** it re-syncs from the leaders and rejoins the ISR; leadership is rebalanced back to preferred leaders.

## Alternatives considered
- RF=2: survives one failure, but with min ISR 2 every single failure blocks writes, and with min ISR 1 it risks losing acknowledged data.
- Managed Kafka: moves broker operations to a provider, but still needs the same topic settings.

## Consequences and limitations
- Roughly 3× Kafka's storage and network traffic, and more operational work.
- Higher produce latency (waiting for followers to replicate).
- Replication protects against broker loss, **not** against bad data or a bad deploy. Idempotent consumers, the DLT and replay are still needed.
- None of this has been measured in this project.
