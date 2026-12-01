-- Umbrae open access and Umbrae bans. Neither holds Umbrae content, and a
-- membership purge keeps both.
--
-- `umbrae_bans`: accounts that may not use Umbrae here, members included,
-- added and lifted on the admin Umbrae page. `purged_at` is set once the
-- banned account's moderation-only copy is purged.
CREATE TABLE umbrae_bans (
    did       TEXT        PRIMARY KEY,
    banned_by TEXT        NOT NULL,
    banned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    purged_at TIMESTAMPTZ
);

-- `umbrae_open_users`: accounts that used Umbrae here through open access,
-- without being members; written at most once an hour per account.
CREATE TABLE umbrae_open_users (
    did      TEXT        PRIMARY KEY,
    first_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
