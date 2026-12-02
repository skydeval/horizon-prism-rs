-- Umbrae private listRecords runs newest first by sortAt, then uri, every
-- collection alike: the earlier of a record's createdAt and Prism's first
-- sighting, in Unix milliseconds, or its first sighting when it has no
-- createdAt.
CREATE INDEX IF NOT EXISTS private_space_records_pa_record_sort ON private_space_records
  (space_id, repo, checked,
   ((floor(extract(epoch from (LEAST(first_at, COALESCE(created_at, first_at)) - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint) DESC,
   uri COLLATE "C" DESC)
  WHERE checked IN ('pa_post', 'pa_repost', 'pa_like', 'pa_threadgate', 'pa_postgate');
