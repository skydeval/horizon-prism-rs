-- Umbrae v0.10.6: an owner's block space (tools.umbrae.space at `blocks`)
-- held as its own kind; the new records under words of their own.
ALTER TABLE private_spaces DROP CONSTRAINT IF EXISTS private_spaces_kind_check;
ALTER TABLE private_spaces ADD CONSTRAINT private_spaces_kind_check
  CHECK (kind IN ('group', 'only_me', 'labeler', 'community', 'everyone', 'profile', 'private', 'blocks'));
-- A block space delegated before is its own kind now.
UPDATE private_spaces SET kind = 'blocks' WHERE kind = 'group' AND uri LIKE 'at:space/%/tools.umbrae.space/blocks';

ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'pa_post', 'pa_like', 'pa_repost', 'pa_threadgate', 'pa_postgate', 'pa_rules', 'pa_approval',
                     'space_label', 'block', 'status', 'verification', 'feed_generator', 'starterpack', 'list_opt_out',
                     'other', 'invalid', 'withheld'));

-- A pair from the owner's block space is `hidden`: enforced as any block,
-- never shown as a block notice. A pair may come from both a list and the
-- block space, so the flag is part of the key.
ALTER TABLE private_umbrae_blocks ADD COLUMN hidden boolean NOT NULL DEFAULT false;
ALTER TABLE private_umbrae_blocks DROP CONSTRAINT IF EXISTS private_umbrae_blocks_pkey;
ALTER TABLE private_umbrae_blocks ADD PRIMARY KEY (owner, blocked, hidden);
