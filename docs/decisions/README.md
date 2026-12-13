# Architecture decision records

Short records of the decisions that shape this system. Each one states the **context**, the **decision**, the
**alternatives** considered, the **consequences** and the **limitations**. Records are not rewritten when circumstances
change; a new record supersedes an old one instead.

> Educational simulation. Synthetic data only. Not a payment processor.

| # | Decision | Status |
|---|---|---|
| [0001](0001-use-kafka-as-event-backbone.md) | Use Apache Kafka as the event backbone | Accepted |
| [0002](0002-account-id-as-message-key.md) | Use `accountId` as the message key | Accepted |
| [0003](0003-transactional-outbox.md) | Publish events through a transactional outbox | Accepted |
| [0004](0004-idempotent-consumers.md) | Make every consumer idempotent | Accepted |
| [0005](0005-separate-consumer-groups.md) | Ledger and fraud use separate consumer groups | Accepted |
| [0006](0006-single-broker-local-deployment.md) | The local deployment uses one Kafka broker | Accepted |
| [0007](0007-moving-to-multiple-brokers.md) | What changes when moving to multiple brokers | Proposed (not implemented) |
| [0008](0008-blocking-retries-and-dead-letter-topic.md) | Blocking retries plus a dead-letter topic, not retry topics | Accepted |
| [0009](0009-shared-database-owned-by-api.md) | One shared PostgreSQL database, schema owned by api-service | Accepted |
