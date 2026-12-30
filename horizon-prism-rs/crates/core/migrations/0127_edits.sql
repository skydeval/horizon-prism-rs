-- Edits. Prism is never in the write path:
-- it sees edits through the firehose and Umbrae sync.
--
-- - `private_posts.edited_at`, `private_space_records.edited_at`: Prism's
--   sighting of the latest version of a post that changed it (a new CID).
-- - `private_post_versions`: each earlier version of a kryphocron post, as
--   its row held it, read back through the private pipeline.
--   `seen_at` is when it became current; `replaced_at` when the next one
--   did. Gone with the post. A private-tier table.
-- - `private_umbrae_post_versions`: each earlier version of an Umbrae
--   space post, its value as synced. Gone with the post. A private-tier
--   table.
-- - `post_late_edits`: a ready member's public post edited more than 5
--   minutes and at most 30 days after Prism first saw it: each such
--   version, with the CID it replaced, by Prism's sighting. Gone when the
--   author deletes the post.
ALTER TABLE private_posts ADD COLUMN edited_at timestamptz;

CREATE TABLE private_post_versions AS
  SELECT uri, cid, audience_uri, reply_root_uri, reply_parent_uri, reply_root_cid, reply_parent_cid,
         encoded_content, encoded_codec, encoded_generation, plaintext_text, created_at, indexed_at,
         facets, embed, langs, self_labels, fronters, poll, quote_uri, mention_dids, media_kinds,
         cid_at AS seen_at, now() AS replaced_at
  FROM private_posts WITH NO DATA;
ALTER TABLE private_post_versions ADD PRIMARY KEY (uri, cid);
ALTER TABLE private_post_versions ADD FOREIGN KEY (uri) REFERENCES private_posts (uri) ON DELETE CASCADE;

ALTER TABLE private_space_records ADD COLUMN edited_at timestamptz;

CREATE TABLE private_umbrae_post_versions (
  space_id    bigint NOT NULL,
  repo        text NOT NULL,
  collection  text NOT NULL,
  rkey        text NOT NULL,
  cid         text NOT NULL,
  value       bytea NOT NULL,
  seen_at     timestamptz NOT NULL,
  replaced_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (space_id, repo, collection, rkey, cid),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);

CREATE TABLE post_late_edits (
  uri          text NOT NULL,
  author_did   text NOT NULL,
  cid          text NOT NULL,
  record       jsonb NOT NULL,
  replaced_cid text NOT NULL,
  seen_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (uri, cid)
);
CREATE INDEX post_late_edits_author ON post_late_edits (author_did);
