-- Umbrae v0.3.0 (umbrae-sync amendment A-144): a tools.umbrae.bookmark in
-- its owner's only-me space is held as 'bookmark'.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'label', 'labeler_profile',
                     'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'other', 'invalid', 'withheld'));
CREATE INDEX IF NOT EXISTS private_space_records_bookmarks ON private_space_records (space_id, rkey COLLATE "C" DESC) WHERE checked = 'bookmark';
