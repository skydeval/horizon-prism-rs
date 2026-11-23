-- Horizon Amp's music modules (app.nearhorizon.music.*): a member's own
-- playlists, one row per (account, list id), shaped as client_settings
-- (the reserved key `$prefs` holds the member's preferences); and the
-- operator's marks: a member whose sharing is off, and songs removed from
-- sharing. Links only, never audio.
CREATE TABLE music_lists (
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
CREATE TABLE music_share_off (
    did           TEXT        PRIMARY KEY,
    turned_off_by TEXT        NOT NULL,
    at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE music_songs_removed (
    did        TEXT        NOT NULL,
    song_id    TEXT        NOT NULL,
    removed_by TEXT        NOT NULL,
    at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (did, song_id)
);
