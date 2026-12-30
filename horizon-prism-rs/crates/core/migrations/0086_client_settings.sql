-- A member's client settings (app.nearhorizon.settings.*): one row per
-- (account, setting name). `value` is kept whole and never interpreted;
-- a deleted setting is a tombstone (`deleted`, `value` NULL) that keeps
-- its `updated_at`, so an older put of it is still ignored. `size` is the
-- value's serialized length, for the per-account total.
CREATE TABLE client_settings (
    did        TEXT        NOT NULL,
    key        TEXT        NOT NULL,
    value      JSONB,
    size       INTEGER     NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL,
    deleted    BOOLEAN     NOT NULL DEFAULT false,
    PRIMARY KEY (did, key),
    CHECK (deleted = (value IS NULL)),
    CHECK (size >= 0)
);
