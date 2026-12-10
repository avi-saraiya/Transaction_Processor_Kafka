-- V2: synthetic accounts acct-1000 .. acct-2999 (2,000 accounts), each opening with 5,000.00 CAD.
-- Fictional data for local development, tests and load experiments. Not real accounts.
INSERT INTO accounts (account_id, currency, opening_balance, balance)
SELECT 'acct-' || n, 'CAD', 5000.00, 5000.00
FROM generate_series(1000, 2999) AS n
ON CONFLICT (account_id) DO NOTHING;
