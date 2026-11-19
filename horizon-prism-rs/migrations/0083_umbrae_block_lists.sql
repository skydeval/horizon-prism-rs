-- Umbrae v0.4.1 (umbrae-sync amendment A-148): an owner's hidden lists,
-- list items and exemptions are held from their only-me space; the block
-- lists among them are enforced through the derived pairs below.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'other', 'invalid', 'withheld'));

-- `owner` blocks `blocked` by a hidden block list in the owner's only-me
-- space (`space_id`), recomputed on every apply of that space; gone with it.
CREATE TABLE IF NOT EXISTS private_umbrae_blocks (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  owner    text NOT NULL,
  blocked  text NOT NULL,
  PRIMARY KEY (owner, blocked)
);
CREATE INDEX IF NOT EXISTS private_umbrae_blocks_blocked ON private_umbrae_blocks (blocked);
CREATE INDEX IF NOT EXISTS private_umbrae_blocks_space ON private_umbrae_blocks (space_id);
