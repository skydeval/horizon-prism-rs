-- Umbrae post lists run newest first by sortAt, then uri: the earlier of a
-- record's createdAt and Prism's first sighting, in Unix milliseconds, so a
-- future-dated post sits at its first sighting and a back-dated one at its
-- createdAt. Thread replies run oldest first by the same key.
CREATE INDEX IF NOT EXISTS private_space_records_feed_sort ON private_space_records
  (space_id,
   ((floor(extract(epoch from (LEAST(first_at, COALESCE(created_at, first_at)) - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint) DESC,
   uri COLLATE "C" DESC)
  WHERE checked IN ('post', 'repost');
CREATE INDEX IF NOT EXISTS private_space_records_author_sort ON private_space_records
  (repo,
   ((floor(extract(epoch from (LEAST(first_at, COALESCE(created_at, first_at)) - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint) DESC,
   uri COLLATE "C" DESC)
  WHERE checked IN ('post', 'repost');
CREATE INDEX IF NOT EXISTS private_space_records_parent_sort ON private_space_records
  (reply_parent,
   ((floor(extract(epoch from (LEAST(first_at, COALESCE(created_at, first_at)) - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint),
   uri COLLATE "C")
  WHERE checked IN ('post', 'pa_post');

-- A community feed's posts are kept at their sortAt.
UPDATE private_umbrae_feed_posts fp SET created_at = r.first_at
  FROM private_space_records r
  WHERE (r.space_id, r.repo, r.collection, r.rkey) = (fp.space_id, fp.repo, fp.collection, fp.rkey)
    AND r.first_at < fp.created_at;
CREATE INDEX IF NOT EXISTS private_umbrae_feed_posts_sort ON private_umbrae_feed_posts
  (feed_uri,
   ((floor(extract(epoch from (created_at - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint) DESC,
   post_uri COLLATE "C" DESC);
