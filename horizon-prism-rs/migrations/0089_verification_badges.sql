-- Badge records (app.nearhorizon.verification.badge) beside the stock
-- verification records: each row's collection, and a badge record's raw
-- `badge` id (NULL for a stock record). Resolved to this Prism's badges
-- when read, so a verifier's mapping can change without re-indexing.
ALTER TABLE verifications
    ADD COLUMN collection TEXT NOT NULL DEFAULT 'app.bsky.graph.verification',
    ADD COLUMN badge      TEXT;
