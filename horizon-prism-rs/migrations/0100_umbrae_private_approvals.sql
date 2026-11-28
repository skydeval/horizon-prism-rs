-- Umbrae v0.9.1: a private account's approvals (tools.umbrae.private.approval)
-- in its private space, held under a word of their own.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'pa_post', 'pa_like', 'pa_repost', 'pa_threadgate', 'pa_postgate', 'pa_rules', 'pa_approval',
                     'other', 'invalid', 'withheld'));
