# ADR 0009: One shared PostgreSQL database, schema owned by api-service

**Status:** Accepted

## Context
Three services persist data: the API (transactions, outbox), the ledger (ledger entries, balances, status) and
fraud (fraud results). Microservice guidance usually gives each service its own database. This is a single-developer
educational project running on one laptop.

## Decision
- One PostgreSQL 17 database (`ftp`). **api-service's Flyway migrations own the whole schema**; the consumers disable Flyway. Their tests run api-service's migration files directly, so there is no copied DDL.
- The ledger reads and updates `transactions` and `accounts`. Before applying an event it checks the event against the stored transaction row (the source of truth).
- Fraud reads and writes **only** `fraud_results`, which has no foreign keys, so it could move to its own database without code changes.
- Rules are enforced with constraints (UNIQUE, CHECK, FK), not only in Java. Money is `NUMERIC(19,4)`.
- Data access uses explicit SQL through JdbcTemplate/JdbcClient (no JPA), because the SQL *is* the design: `ON CONFLICT`, `FOR UPDATE SKIP LOCKED`, `FOR NO KEY UPDATE`.

## Alternatives considered
| Alternative | Why not |
|---|---|
| Database per service | The ledger would need its own copy of accounts and transactions, and would report outcomes back through events (for example `transactions.processed`), which is eventual consistency of status. More realistic, but a lot more moving parts for a learning project. |
| Each service runs its own migrations | Several owners of one schema can race and conflict. |

## Consequences
- Foreign keys and cross-table checks give strong integrity (for example a ledger entry cannot reference a non-existent transaction).
- The transaction status the API returns is always current, because the ledger writes it directly.
- One `verify-ledger.sh` query can check global invariants.

## Limitations
- **Coupling:** a schema change can affect every service, and all services share one failure domain.
- **Shared bottleneck:** every service commits to the same WAL. M9 measured this as the main throughput limit (B-diag: 830 tx/s with `synchronous_commit=off` against 364 tx/s with it on, for 3 consumers).
- **Lock interaction:** an early ledger `FOR UPDATE` blocked the API's foreign-key checks; fixed with `FOR NO KEY UPDATE` and a 2 s `lock_timeout` (M6).
