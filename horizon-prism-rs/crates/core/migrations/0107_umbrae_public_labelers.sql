-- Umbrae public labelers: cairn lists a public moderation labeler's Umbrae
-- twin with `public: true`, under the labeler's public DID. NULL on rows
-- from before: not public.
ALTER TABLE private_spaces ADD COLUMN IF NOT EXISTS labeler_public boolean;
