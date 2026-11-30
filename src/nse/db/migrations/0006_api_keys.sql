-- Unlimited Bearer API keys stored as SHA-256 hashes in ctl (Invariant 5, D11, D16, TASK-11).
-- Lives strictly in schema ctl (never serve) so dropping/rebuilding serve.articles never touches keys.

CREATE TABLE IF NOT EXISTS ctl.api_keys (
    key_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL CHECK (btrim(owner) <> ''),
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE CHECK (length(key_hash) = 64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_api_keys_owner
    ON ctl.api_keys (owner);

CREATE INDEX IF NOT EXISTS idx_api_keys_prefix
    ON ctl.api_keys (key_prefix);
