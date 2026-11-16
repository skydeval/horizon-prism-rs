-- Umbrae labelers from cairn (umbrae-sync amendment A-143): no labeler
-- groups, no reader account. Each labeler is a private-tier space row
-- keyed by its Umbrae id, with its kind and state as cairn's
-- listLabelers last gave them.
ALTER TABLE private_spaces ADD COLUMN IF NOT EXISTS labeler_kind text CHECK (labeler_kind IN ('moderation', 'labels_only'));
ALTER TABLE private_spaces ADD COLUMN IF NOT EXISTS labeler_state text CHECK (labeler_state IN ('active', 'retired'));

-- Labeler groups synced the old way, and their records, labels and kept
-- state: cairn's pull replaces them.
DELETE FROM private_spaces WHERE kind = 'labeler' AND labeler_kind IS NULL;
DELETE FROM worker_state WHERE key IN ('umbrae_reader', 'umbrae_cairn_labeler_ids') OR key LIKE 'aster\_reveal\_holders\_umbrae\_%';
