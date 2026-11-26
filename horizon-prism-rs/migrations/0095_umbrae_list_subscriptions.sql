-- Umbrae v0.7.0 list subscriptions (umbrae-communities design §11): each
-- subscription an owner holds in their only-me space, by the list it names,
-- recomputed with their blocks; looked up by list for a recompute when the
-- list's space changes.
CREATE TABLE IF NOT EXISTS private_umbrae_list_subscriptions (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  owner    text NOT NULL,
  sub_uri  text NOT NULL,
  list_uri text NOT NULL,
  PRIMARY KEY (owner, sub_uri)
);
CREATE INDEX IF NOT EXISTS private_umbrae_list_subscriptions_list ON private_umbrae_list_subscriptions (list_uri);
CREATE INDEX IF NOT EXISTS private_umbrae_list_subscriptions_space ON private_umbrae_list_subscriptions (space_id);
