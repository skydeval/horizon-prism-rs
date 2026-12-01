-- Raised request limits (`rate_limits.raised`): the accounts whose DID-keyed
-- request limits are `rate_limits.raised_factor` times the usual, one row per
-- account, added and removed on the admin Request limits page. A membership
-- purge keeps it.
CREATE TABLE rate_limits_raised (
    did      TEXT        PRIMARY KEY,
    added_by TEXT        NOT NULL,
    added_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
