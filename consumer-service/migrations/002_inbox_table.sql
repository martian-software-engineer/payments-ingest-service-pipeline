-- Idempotency and ordering support for the ingest consumer.
-- Postgres is the source of truth; Redis is only a cache in front of it.

-- 1. Quarantine duplicates the old consumer already wrote, keeping the first row.
CREATE TABLE IF NOT EXISTS ledger_duplicates (LIKE ledger INCLUDING DEFAULTS);
ALTER TABLE ledger_duplicates ADD COLUMN IF NOT EXISTS quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now();

WITH ranked AS (
  SELECT id, row_number() OVER (PARTITION BY account_id, event_id ORDER BY id) AS rn
  FROM ledger
),
moved AS (
  DELETE FROM ledger l USING ranked r
  WHERE l.id = r.id AND r.rn > 1
  RETURNING l.*
)
INSERT INTO ledger_duplicates (id, event_id, account_id, seq, amount, balance, produced_at, created_at)
SELECT id, event_id, account_id, seq, amount, balance, produced_at, created_at FROM moved;

-- 2. Balances were double counted by those duplicates; rebuild them from the ledger.
UPDATE accounts a
SET balance = s.total, updated_at = now()
FROM (SELECT account_id, SUM(amount) AS total FROM ledger GROUP BY account_id) s
WHERE a.account_id = s.account_id;

-- 3. Inbox: one row per processed event, written in the same transaction as the ledger row.
CREATE TABLE IF NOT EXISTS inbox (
  event_id      UUID PRIMARY KEY,
  account_id    TEXT NOT NULL,
  seq           BIGINT NOT NULL,
  processed_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO inbox (event_id, account_id, seq)
SELECT event_id, account_id, seq FROM ledger
ON CONFLICT (event_id) DO NOTHING;

-- 4. Second line of defence on the ledger itself.
CREATE UNIQUE INDEX IF NOT EXISTS ledger_account_event_uq ON ledger (account_id, event_id);

-- 5. Design B: events waiting on the retry topic. While an account has rows here,
--    newer events for that account are parked behind them so order is kept.
CREATE TABLE IF NOT EXISTS parked_events (
  event_id    UUID PRIMARY KEY,
  account_id  TEXT NOT NULL,
  seq         BIGINT NOT NULL,
  reason      TEXT NOT NULL,
  parked_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS parked_events_account_idx ON parked_events (account_id);
