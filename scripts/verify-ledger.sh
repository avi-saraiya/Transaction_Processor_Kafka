#!/usr/bin/env bash
# Global correctness invariants of the ledger. Exit code 1 if any is violated.
# Safe to run at any time. Prints one line per invariant.
set -euo pipefail
cd "$(dirname "$0")/.."
PSQL="docker compose exec -T postgres psql -U ${POSTGRES_USER:-ftp} -d ${POSTGRES_DB:-ftp} -tAc"

fail=0
check() { # check "<description>" "<SQL returning a count of violations>"
  local n; n=$($PSQL "$2")
  if [[ "$n" == "0" ]]; then echo "  OK    $1"; else echo "  FAIL  $1  (violations: $n)"; fail=1; fi
}

echo "Ledger invariants:"
check "at most one ledger entry per transaction" \
  "select count(*) - count(distinct transaction_id) from ledger_entries"
check "every PROCESSED transaction has a ledger entry" \
  "select count(*) from transactions t where t.status = 'PROCESSED'
     and not exists (select 1 from ledger_entries l where l.transaction_id = t.transaction_id)"
check "every ledger entry belongs to a PROCESSED transaction" \
  "select count(*) from ledger_entries l join transactions t using (transaction_id) where t.status <> 'PROCESSED'"
check "REJECTED transactions have no ledger entry" \
  "select count(*) from transactions t join ledger_entries l using (transaction_id) where t.status = 'REJECTED'"
check "balance = opening balance + credits - debits (every account)" \
  "select count(*) from accounts a left join (
     select account_id, sum(case entry_type when 'CREDIT' then amount else -amount end) as net
       from ledger_entries group by account_id) l using (account_id)
    where a.balance <> a.opening_balance + coalesce(l.net, 0)"
check "no negative balances" "select count(*) from accounts where balance < 0"
check "at most one fraud result per transaction" \
  "select count(*) - count(distinct transaction_id) from fraud_results"
exit $fail
