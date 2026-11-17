-- Umbrae v0.4.0 (umbrae-sync amendment A-146): a tools.umbrae.repost in
-- its subject's space is held as 'repost'; a post's quote target is kept.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'label', 'labeler_profile',
                     'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'other', 'invalid', 'withheld'));

-- The quoted URI of a post's record embed (app.bsky.embed.record or
-- recordWithMedia); nulled when withheld.
ALTER TABLE private_space_records ADD COLUMN IF NOT EXISTS quote text;

-- Replies, likes and reposts to an author's posts, by the parent's (or
-- subject's) author segment of a space URI.
DROP INDEX IF EXISTS private_space_records_parent_author;
CREATE INDEX private_space_records_parent_author ON private_space_records
  (split_part(reply_parent, '/', 7), checked, first_at DESC, uri COLLATE "C" DESC) WHERE checked IN ('post', 'like', 'repost');

-- Feeds and author feeds read posts and reposts in one order.
DROP INDEX IF EXISTS private_space_records_feed;
CREATE INDEX private_space_records_feed ON private_space_records
  (space_id, created_at DESC, uri COLLATE "C" DESC) WHERE checked IN ('post', 'repost');
DROP INDEX IF EXISTS private_space_records_author;
CREATE INDEX private_space_records_author ON private_space_records
  (repo, created_at DESC, uri COLLATE "C" DESC) WHERE checked IN ('post', 'repost');

-- Reposts by subject (repost counts, the viewer's own).
CREATE INDEX IF NOT EXISTS private_space_records_repost_subject ON private_space_records (reply_parent) WHERE checked = 'repost';

-- Quotes by target (quote counts) and by the target's author (quote
-- notifications).
CREATE INDEX IF NOT EXISTS private_space_records_quote ON private_space_records
  (quote, created_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post' AND quote IS NOT NULL;
CREATE INDEX IF NOT EXISTS private_space_records_quote_author ON private_space_records
  (split_part(quote, '/', 7), first_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post' AND quote IS NOT NULL;
