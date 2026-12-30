-- New Umbrae post notifications: the viewer's preference is a record in
-- their own only-me space (tools.umbrae.notificationPrefs at `self`), held
-- under a word of its own; Prism stores no preference of its own.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'pa_post', 'pa_like', 'pa_repost', 'pa_threadgate', 'pa_postgate', 'pa_rules', 'pa_approval',
                     'space_label', 'block', 'status', 'verification', 'feed_generator', 'starterpack', 'list_opt_out',
                     'notify_prefs', 'other', 'invalid', 'withheld'));
-- One already synced as `other` takes its word now.
UPDATE private_space_records r SET checked = 'notify_prefs'
  FROM private_spaces s
  WHERE s.id = r.space_id AND s.kind = 'only_me' AND r.repo = s.authority AND r.checked = 'other'
    AND r.collection = 'tools.umbrae.notificationPrefs' AND r.rkey = 'self';

-- The new-post source: top-level posts per space by first sighting.
CREATE INDEX IF NOT EXISTS private_space_records_top_level ON private_space_records
  (space_id, first_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post' AND reply_parent IS NULL;
