-- Umbrae v0.9.0's sync: a repo its host refuses with RecordsTakendown keeps
-- only what listRecords still lists, and its space is synced in full every
-- day until a full sync has none; accounts that move hosts.
--
-- takendown_repos: the last sync carried a RecordsTakendown repo.
-- moved_at: the authority's host changed; the next sync is full, and a
--   SpaceNotFound until then may be a space deleted before the move.
-- unserved_since: the first SpaceNotFound after a move; shown to nobody,
--   and dropped 72 hours later unless it answers again.
ALTER TABLE private_spaces ADD COLUMN takendown_repos boolean NOT NULL DEFAULT false;
ALTER TABLE private_spaces ADD COLUMN moved_at timestamptz;
ALTER TABLE private_spaces ADD COLUMN unserved_since timestamptz;

-- The host (#atproto_pds) each repo of a space last synced from, so a move
-- is seen at the next sync.
CREATE TABLE private_umbrae_hosts (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  did      text   NOT NULL,
  pds      text   NOT NULL,
  PRIMARY KEY (space_id, did)
);
