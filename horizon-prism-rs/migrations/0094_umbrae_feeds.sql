-- Umbrae v0.7.0 community feeds (umbrae-communities design §7): a held
-- feed's current authors, and the first posts of threads sent to it; both
-- derived at apply and gone with their record.
CREATE TABLE IF NOT EXISTS private_umbrae_feed_authors (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  feed_uri   text NOT NULL,
  did        text NOT NULL,
  PRIMARY KEY (feed_uri, did),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS private_umbrae_feed_authors_did ON private_umbrae_feed_authors (did);
CREATE INDEX IF NOT EXISTS private_umbrae_feed_authors_record ON private_umbrae_feed_authors (space_id, repo, collection, rkey);

CREATE TABLE IF NOT EXISTS private_umbrae_feed_posts (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  feed_uri   text NOT NULL,
  post_uri   text NOT NULL,
  author     text NOT NULL,
  created_at timestamptz NOT NULL,
  PRIMARY KEY (feed_uri, post_uri),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS private_umbrae_feed_posts_page ON private_umbrae_feed_posts (feed_uri, created_at DESC, post_uri COLLATE "C" DESC);
CREATE INDEX IF NOT EXISTS private_umbrae_feed_posts_post ON private_umbrae_feed_posts (post_uri);
CREATE INDEX IF NOT EXISTS private_umbrae_feed_posts_record ON private_umbrae_feed_posts (space_id, repo, collection, rkey);
