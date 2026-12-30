-- Umbrae v0.8.0 community labelers: a labeler cairn lists with a community
-- and a policy naming this Prism shows only to that community's members.
-- NULL on rows from before: not held until cairn lists them again.
ALTER TABLE private_spaces ADD COLUMN IF NOT EXISTS labeler_community boolean;
