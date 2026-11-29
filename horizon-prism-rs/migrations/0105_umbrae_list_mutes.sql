-- `owner` mutes `muted` by a subscribed mute list, from the owner's only-me
-- space (`space_id`): one way, on Prism's hidden, community and private
-- surfaces only. Recomputed on every apply of that space; gone with it.
CREATE TABLE IF NOT EXISTS private_umbrae_mutes (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  owner    text NOT NULL,
  muted    text NOT NULL,
  PRIMARY KEY (owner, muted)
);
CREATE INDEX IF NOT EXISTS private_umbrae_mutes_muted ON private_umbrae_mutes (muted);
CREATE INDEX IF NOT EXISTS private_umbrae_mutes_space ON private_umbrae_mutes (space_id);
