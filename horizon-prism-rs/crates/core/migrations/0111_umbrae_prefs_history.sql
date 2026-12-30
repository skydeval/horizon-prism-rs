-- New Umbrae post notifications with no backfill (Umbrae v0.10.13): every
-- version of an account's tools.umbrae.notificationPrefs Prism has seen, as
-- umbrae::notify::PrefsHistory keeps them. One row per account: the
-- history's floor (Prism's latest sighting of a version), its versions as
-- [[effective_ms, "off" | "groups" | "all"], ...] in effect order, and the
-- CID of the version last observed (NULL once the record is gone). Records
-- held before this migration get one version each, from Prism's sighting,
-- when their only-me space is next applied or at the next start.
CREATE TABLE IF NOT EXISTS private_umbrae_prefs_history (
  did        text PRIMARY KEY,
  floor_ms   bigint NOT NULL,
  versions   jsonb NOT NULL DEFAULT '[]'::jsonb,
  cid        text,
  updated_at timestamptz NOT NULL DEFAULT now()
);
