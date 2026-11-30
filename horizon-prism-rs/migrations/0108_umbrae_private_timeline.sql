-- tools.umbrae.private.getTimeline and getAdmitting (Umbrae v0.10.10): an
-- account's posts and reposts in private spaces by the earlier of createdAt
-- and Prism's first sighting, in Unix milliseconds, and an owner's
-- approvals by the account they name.
CREATE INDEX IF NOT EXISTS private_space_records_pa_timeline ON private_space_records
  (repo,
   ((floor(extract(epoch from (LEAST(first_at, COALESCE(created_at, first_at)) - timestamptz '1970-01-01 00:00:00+00')) * 1000))::bigint) DESC,
   uri COLLATE "C" DESC)
  WHERE checked IN ('pa_post', 'pa_repost');
CREATE INDEX IF NOT EXISTS private_space_records_pa_approval ON private_space_records (reply_parent, space_id)
  WHERE checked = 'pa_approval';
