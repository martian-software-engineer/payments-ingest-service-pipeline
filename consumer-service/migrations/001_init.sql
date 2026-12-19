CREATE TABLE IF NOT EXISTS accounts (
  account_id  TEXT PRIMARY KEY,
  balance     NUMERIC(18, 2) NOT NULL DEFAULT 0,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ledger (
  id           BIGSERIAL PRIMARY KEY,
  event_id     UUID NOT NULL,
  account_id   TEXT NOT NULL,
  seq          BIGINT NOT NULL,
  amount       NUMERIC(18, 2) NOT NULL,
  balance      NUMERIC(18, 2) NOT NULL,
  produced_at  TIMESTAMPTZ NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS ledger_account_idx ON ledger (account_id);
