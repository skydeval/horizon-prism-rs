-- New-post levels from tools.umbrae.notification.putPreferences (Umbrae
-- v0.11.0, umbrae::notify::Receipts): each call as Prism received it,
-- [[at_ms, "off" | "groups" | "all", expires_ms], ...] oldest first. They
-- govern from when Prism drops an account's only-me copy, recorded in
-- `versions` as [effective_ms, "receipts"]. Gone with the history row.
ALTER TABLE private_umbrae_prefs_history ADD COLUMN IF NOT EXISTS receipts jsonb NOT NULL DEFAULT '[]'::jsonb;
