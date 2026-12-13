# Testing

> All tests use synthetic data only. Integration and end-to-end tests need a running Docker daemon
> (Testcontainers starts PostgreSQL 17.12 and Kafka 4.2.2, the same images as docker-compose).

## Commands

Times are Maven's reported totals on the development machine (16 cores, WSL2) and only a rough guide.

| Suite | Command | Needs Docker | Approx. time |
|---|---|---|---|
| Everything | `mvn verify` | yes | ~3 min (124 tests) |
| Unit only | `mvn verify -DexcludedGroups=integration,e2e` | **no** | ~30 s (64 tests, incl. 6 load-generator) |
| Integration only | `mvn verify -Dgroups=integration` | yes | ~2 min (54 tests) |
| End-to-end only | `mvn -pl e2e-tests -am verify -Dgroups=e2e` | yes | ~1 min (6 scenarios) |
| One module | `mvn -pl ledger-consumer -am verify` | yes | ~1 min |
| One test class | `mvn -pl ledger-consumer -am verify -Dtest=DeadLetterIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false` | yes | |

Suites are selected with JUnit 5 tags. `@Tag("integration")` is on the meta-annotations
`@ApiIntegrationTest`, `@LedgerIntegrationTest` and `@FraudIntegrationTest`, and `@Tag("e2e")` is on the
end-to-end class. Untagged tests are pure unit tests.

End-to-end process logs: `e2e-tests/target/e2e-logs/{api-service,ledger-consumer,fraud-consumer}.log`.

## Test levels

| Level | What runs | Examples |
|---|---|---|
| **Unit** | Plain JUnit, no Spring context, no I/O | validation rules, request hashing, `TransactionService` branches (mocked repositories), event mapping and serialisation, event parsing and validation, ledger arithmetic, fraud rules, failure classification, backoff |
| **Integration** | One Spring application against real PostgreSQL and Kafka containers | API and DB constraints, outbox atomicity and publishing, ledger idempotency and ordering, fraud results, retries and the DLT |
| **End-to-end** | The three real executable jars as **separate OS processes** against containers, driven only through HTTP, SQL and Kafka | full flow, retries, crashes, outages |

## Failure scenarios covered

| Scenario | Where |
|---|---|
| Invalid input rejected (400 with field errors), unknown fields, client-supplied balance | `TransactionApiIntegrationTest`, `CreateTransactionRequestValidationTest` |
| Same request retried (sequentially and 8× concurrently) creates one transaction | `TransactionApiIntegrationTest`, `TransactionServiceTest`, e2e #2 |
| Idempotency key reused with different content gives 409 | `TransactionApiIntegrationTest`, `TransactionServiceTest` |
| DB constraints hold even if application validation is bypassed | `TransactionApiIntegrationTest` |
| Transaction and outbox row commit or roll back together | `OutboxIntegrationTest`, `OutboxWriteFailureIntegrationTest` |
| Kafka unavailable: event kept, retried with backoff, published after recovery | `OutboxIntegrationTest`, e2e #4 |
| Publisher crash: lease expires and another instance resumes | `OutboxIntegrationTest`, e2e #6 (API SIGKILL with unpublished rows) |
| Concurrent publishers publish each event exactly once | `OutboxIntegrationTest` |
| Crash after publish, before marking: duplicate with same eventId | `OutboxIntegrationTest` |
| Duplicate delivery (same eventId; new eventId) applied once | `LedgerConsumerIntegrationTest`, `FraudConsumerIntegrationTest`, e2e #2 |
| DB failure mid-transaction: rollback, no ack, redelivery, applied once | `LedgerFailureIntegrationTest` |
| Real PostgreSQL lock timeout retried as transient | `LedgerConsumerIntegrationTest` |
| Transient failure exhausted: DLT + `PROCESSING_FAILED`, then replay after fix | `DeadLetterIntegrationTest` |
| Malformed / ghost / contradicting events: DLT without retries; partition not blocked | `DeadLetterIntegrationTest`, `LedgerConsumerIntegrationTest`, `FraudConsumerIntegrationTest` |
| Overdraft gives `REJECTED` (business outcome, not retried) | `LedgerConsumerIntegrationTest`, e2e #3 |
| Per-account ordering across parallel partitions | `LedgerConsumerIntegrationTest` |
| Consumer groups independent; ledger works while fraud is down | `ConsumerGroupIndependenceTest`, e2e #5 |
| More consumers than partitions leaves one idle | `PartitionLimitTest` |
| Consumer crash (SIGKILL): nothing lost, nothing duplicated after restart | e2e #5 |

## Conventions
- **No sleeps for synchronisation.** Asynchronous outcomes are awaited with Awaitility (poll and timeout).
  The single `Thread.sleep` in the suite deliberately *holds a database lock* for the lock-timeout test.
- **Isolation without cleanup.** Every test uses fresh random transaction IDs and its own synthetic accounts,
  so tests never truncate tables or depend on order. The exception is e2e, where recovery scenarios run last.
- **Failure paths are tested with real failures where practical**: a paused Kafka container, SIGKILLed
  processes, a held PostgreSQL row lock. Mocks are used only where a real failure can't be produced on demand
  (e.g. "DB fails after the balance update").
