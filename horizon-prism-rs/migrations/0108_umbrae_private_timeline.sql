-- tools.umbrae.private.getTimeline and getAdmitting: a private account's own
-- posts and reposts in its space by the earlier of createdAt and Prism's
-- first sighting, and an owner's approvals by the account they name.
CREATE INDEX IF NOT EXISTS private_space_records_pa_timeline ON private_space_records
  (space_id, repo, (LEAST(first_at, COALESCE(created_at, first_at))) DESC, uri COLLATE "C" DESC)
  WHERE checked IN ('pa_post', 'pa_repost');
CREATE INDEX IF NOT EXISTS private_space_records_pa_approval ON private_space_records (reply_parent, space_id)
  WHERE checked = 'pa_approval';
