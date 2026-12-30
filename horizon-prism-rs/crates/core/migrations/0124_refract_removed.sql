-- Refract: the accounts an operator removed. Discovery never adds one of
-- them again; only an operator adding it does, which deletes its row here.
-- Kept apart from refract_dids, so the purge after a removal leaves it; the
-- handle is kept as it was then, for the list of removed accounts.
CREATE TABLE refract_removed (
  did text PRIMARY KEY,
  community text,
  handle text,
  removed_at timestamptz NOT NULL DEFAULT now(),
  removed_by text
);
CREATE INDEX refract_removed_at ON refract_removed (removed_at DESC);
