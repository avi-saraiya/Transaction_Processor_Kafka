# ADR 0002: Use `accountId` as the message key

**Status:** Accepted

## Context
Kafka guarantees order only **within a partition**, and the producer chooses the partition by hashing the message
key. The ledger's decisions depend on order *per account*: whether a debit is `REJECTED` for insufficient funds
depends on which credits were applied before it. Order *between* accounts does not matter.

## Decision
Every event on `transactions.created` is keyed by `accountId`. All events for one account land in the same
partition, and Spring runs one listener thread per partition, so one account's events are applied in publish order
while different accounts proceed in parallel.

## Alternatives considered
| Alternative | Why not |
|---|---|
| `transactionId` as the key | Spreads load evenly, but one account's events land on different partitions and can be applied out of order: a debit could be processed before the credit that funds it. |
| No key (round-robin / sticky partitioner) | Same problem as above, with no ordering at all. |
| A single partition | Total order, but no parallelism at all: one consumer for the whole system. |
| Customer ID | Coarser than needed; one customer's accounts don't need ordering between them. |

## Consequences
- **Correct per-account ordering:** verified in M4 (20 accounts × 10 interleaved events, each applied in order) and in every M9 run (0 ordering violations).
- **The partition count caps parallelism** inside one consumer group (M5 `PartitionLimitTest`, M9 experiment B: a 4th consumer on 3 partitions sat idle).
- The DLT keeps the same partition number and the replay script re-produces with the original key, so replayed events return to the account's partition.

## Limitations
- **Hot accounts:** a single extremely busy account is limited to one partition and one thread.
- **Changing the partition count remaps keys** (`hash(key) % partitions`). During the transition an account's new events can be consumed before its old ones. That is why M9 experiment C used throwaway environments instead of altering the live topic.
- **Ordering is only as good as the publisher.** If the outbox fails to send event A and then sends event B for the same account, B reaches Kafka first (documented in M3). Strict ordering would require publishing only the oldest unpublished event per account.
