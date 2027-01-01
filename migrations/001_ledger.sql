-- Companion PostgreSQL schema for Meridian Ledger.
-- Enforces positive exact minor-unit amounts, idempotency uniqueness,
-- and indexed FOR UPDATE SKIP LOCKED outbox leasing.

CREATE TABLE accounts (
    id              TEXT PRIMARY KEY,
    currency        TEXT NOT NULL CHECK (char_length(currency) = 3),
    balance_minor   BIGINT NOT NULL DEFAULT 0,
    allow_overdraft BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE journal_entries (
    id              BIGSERIAL PRIMARY KEY,
    currency        TEXT NOT NULL CHECK (char_length(currency) = 3),
    idempotency_key TEXT NOT NULL UNIQUE,
    description     TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ledger_lines (
    id               BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    account_id       TEXT NOT NULL REFERENCES accounts(id),
    direction        TEXT NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount_minor     BIGINT NOT NULL CHECK (amount_minor > 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_ledger_lines_account ON ledger_lines(account_id, journal_entry_id);

CREATE TABLE payout_outbox (
    id               BIGSERIAL PRIMARY KEY,
    journal_entry_id BIGINT NOT NULL REFERENCES journal_entries(id),
    destination      TEXT NOT NULL,
    amount_minor     BIGINT NOT NULL CHECK (amount_minor > 0),
    currency         TEXT NOT NULL CHECK (char_length(currency) = 3),
    status           TEXT NOT NULL CHECK (status IN ('pending', 'leased', 'sent', 'dead_letter')) DEFAULT 'pending',
    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL DEFAULT 5,
    lease_owner      TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Worker claim query pattern:
-- SELECT id FROM payout_outbox
-- WHERE status = 'pending' OR (status = 'leased' AND lease_expires_at <= now())
-- ORDER BY id
-- LIMIT $1
-- FOR UPDATE SKIP LOCKED;
CREATE INDEX idx_payout_outbox_claimable
    ON payout_outbox(status, lease_expires_at, id)
    WHERE status IN ('pending', 'leased');
