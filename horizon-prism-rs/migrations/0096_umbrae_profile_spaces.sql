-- Umbrae v0.7.3: an account's profile space (key `profile`) holds its one
-- hidden profile, and is held as its own kind, no longer a group.
ALTER TABLE private_spaces DROP CONSTRAINT IF EXISTS private_spaces_kind_check;
ALTER TABLE private_spaces ADD CONSTRAINT private_spaces_kind_check
  CHECK (kind IN ('group', 'only_me', 'labeler', 'community', 'everyone', 'profile'));
UPDATE private_spaces SET kind = 'profile' WHERE kind = 'group' AND uri LIKE 'at:space/%/tools.umbrae.space/profile';

-- Owners known to have, or to have deleted, a profile space (Umbrae
-- v0.7.4): their legacy profile copies are never read again. Kept until
-- the account is purged.
CREATE TABLE IF NOT EXISTS private_umbrae_profile_owners (
  did     text PRIMARY KEY,
  at      timestamptz NOT NULL DEFAULT now(),
  deleted boolean NOT NULL DEFAULT false
);
INSERT INTO private_umbrae_profile_owners (did)
SELECT DISTINCT authority FROM private_spaces WHERE kind = 'profile' AND NOT pending
ON CONFLICT (did) DO NOTHING;
