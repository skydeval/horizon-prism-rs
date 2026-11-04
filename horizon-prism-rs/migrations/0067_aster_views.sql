-- One row per `app.nearhorizon.aster.getPost` call by a listed account.
--
-- - `subject_uri`: the URI as given, cut to 512 bytes.
-- - `author_did`: the URI's DID; null when the URI names none.
-- - `outcome`: `shown` (a post was returned), `withheld` (the moderation
--   gate), `invalid` (not a post URI), or the gap answered: `deleted`,
--   `not-found`, `upstream-unavailable`, `content-stripped`.
-- - `subject_cid`: the returned post's CID, on `shown` rows.
-- - `embedded_uris`: the post URIs the returned post embeds.
--
-- Rows are deleted `aster.log_retention_days` after `at`, whatever became
-- of the author's account meanwhile. `IF NOT EXISTS` lets a database whose
-- migration record was removed to go back to an earlier release upgrade
-- again.
CREATE TABLE IF NOT EXISTS aster_views (
  id            bigserial   PRIMARY KEY,
  viewer_did    text        NOT NULL,
  subject_uri   text        NOT NULL CHECK (octet_length(subject_uri) <= 512),
  author_did    text,
  outcome       text        NOT NULL CHECK (outcome IN ('shown', 'withheld', 'invalid', 'deleted', 'not-found', 'upstream-unavailable', 'content-stripped')),
  subject_cid   text,
  embedded_uris text[]      NOT NULL DEFAULT '{}',
  at            timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS aster_views_viewer ON aster_views (viewer_did, at DESC);
CREATE INDEX IF NOT EXISTS aster_views_author ON aster_views (author_did, at DESC);
CREATE INDEX IF NOT EXISTS aster_views_at ON aster_views (at);
