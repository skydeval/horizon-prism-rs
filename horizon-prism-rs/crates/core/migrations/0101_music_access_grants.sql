-- Horizon Amp's list (`music.access`): the accounts given Amp besides the
-- level's own, one row per account. `source` is `operator` for the admin
-- Music page's Amp list; another writer (a paid plan) names its own. A
-- grant is active while `expires_at` is null or in the future. A
-- membership purge keeps it.
CREATE TABLE music_access_grants (
    did        TEXT        PRIMARY KEY,
    source     TEXT        NOT NULL,
    granted_by TEXT        NOT NULL,
    granted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ
);
