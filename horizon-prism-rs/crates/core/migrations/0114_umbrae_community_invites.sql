-- Community invitations, for the invited account's Umbrae notifications:
-- one row per invitation, kept after it is answered. `state` is `pending`
-- until the account joins (`joined`), leaves it (`declined`), or a
-- moderator or the operator changes its row first (`withdrawn`). A new
-- invitation after one is answered is a new row. Gone with the community,
-- and with the invited account or its inviter when either is purged.
CREATE TABLE private_umbrae_community_invites (
    id           BIGSERIAL   PRIMARY KEY,
    community_id BIGINT      NOT NULL REFERENCES private_umbrae_communities (id) ON DELETE CASCADE,
    did          TEXT        NOT NULL,
    by_did       TEXT        NOT NULL,
    role         TEXT        NOT NULL,
    invited_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    state        TEXT        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'joined', 'declined', 'withdrawn')),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX private_umbrae_community_invites_did ON private_umbrae_community_invites (did, invited_at DESC, id DESC);
CREATE UNIQUE INDEX private_umbrae_community_invites_pending ON private_umbrae_community_invites (community_id, did) WHERE state = 'pending';
