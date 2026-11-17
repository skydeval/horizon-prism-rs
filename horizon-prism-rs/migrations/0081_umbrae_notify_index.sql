-- Umbrae hidden author feeds and notifications (umbrae-sync amendment
-- A-145).

-- When prism first held each row: notifications sort, page and count by it.
-- Never moved by an update.
ALTER TABLE private_space_records ADD COLUMN IF NOT EXISTS first_at timestamptz;
UPDATE private_space_records SET first_at = LEAST(cid_at, COALESCE(created_at, cid_at)) WHERE first_at IS NULL;
ALTER TABLE private_space_records ALTER COLUMN first_at SET DEFAULT now();
ALTER TABLE private_space_records ALTER COLUMN first_at SET NOT NULL;

-- A URI over 1024 bytes is never listed (its cursor would not fit).
UPDATE private_space_records SET checked = 'invalid', created_at = NULL, reply_root = NULL, reply_parent = NULL
  WHERE checked IN ('post', 'like', 'bookmark') AND octet_length(uri) > 1024;

-- Replies and likes to an author's posts: the parent's (or subject's)
-- author segment of a space URI ('' for a public URI).
CREATE INDEX IF NOT EXISTS private_space_records_parent_author ON private_space_records
  (split_part(reply_parent, '/', 7), checked, first_at DESC, uri COLLATE "C" DESC) WHERE checked IN ('post', 'like');
-- Likes by subject (like counts).
CREATE INDEX IF NOT EXISTS private_space_records_like_subject ON private_space_records (reply_parent) WHERE checked = 'like';

-- One row per DID a held post mentions; gone with its record.
CREATE TABLE IF NOT EXISTS private_space_mentions (
  space_id      bigint NOT NULL,
  repo          text NOT NULL,
  collection    text NOT NULL,
  rkey          text NOT NULL,
  mentioned_did text NOT NULL,
  first_at      timestamptz NOT NULL,             -- the record's, fixed for its life
  uri           text NOT NULL,
  PRIMARY KEY (space_id, repo, collection, rkey, mentioned_did),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS private_space_mentions_did ON private_space_mentions (mentioned_did, first_at DESC, uri COLLATE "C" DESC);

-- When each viewer last read their hidden notifications.
CREATE TABLE IF NOT EXISTS private_umbrae_seen (
  did     text PRIMARY KEY,
  seen_at timestamptz NOT NULL
);
