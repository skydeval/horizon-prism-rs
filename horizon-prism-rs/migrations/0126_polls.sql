-- Polls (`app.nearhorizon.poll`, public) and their votes
-- (`app.nearhorizon.poll.vote`, in each voter's only-me Umbrae space).
--
-- - `nearhorizon_polls`: each poll record read from its author's PDS.
--   `question`, `options` and `ends_at` are frozen at the first sighting.
--   `closed_at` is the effective early close: never before the last time
--   the poll was seen open. `open_seen_at` is that time. `fetched_at` is
--   the last read.
-- - `private_inline_polls`: a poll carried inline by a kryphocron or Umbrae
--   post under the `app.nearhorizon.poll` key, at the post's poll address,
--   frozen at the post's first sighting. `tier` says whose read rule
--   decides who may see it. A private-tier table.
-- - `private_posts.poll`: a kryphocron post's inline poll, served with
--   the post as its fronters are; frozen as above.
-- - `private_umbrae_poll_votes`: the counted vote of each voter in each
--   poll (either kind), with the first sighting of the version counted. A
--   private-tier table.
-- - The partial index finds every vote row at a poll's derived record key.
CREATE TABLE nearhorizon_polls (
  uri          text PRIMARY KEY,
  author_did   text NOT NULL,
  cid          text NOT NULL,
  question     text,
  options      jsonb NOT NULL,
  ends_at      timestamptz NOT NULL,
  closed_at    timestamptz,
  created_at   timestamptz NOT NULL,
  open_seen_at timestamptz NOT NULL,
  fetched_at   timestamptz NOT NULL,
  first_seen   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX nearhorizon_polls_author ON nearhorizon_polls (author_did);

CREATE TABLE private_inline_polls (
  uri        text PRIMARY KEY,
  author_did text NOT NULL,
  tier       text NOT NULL CHECK (tier IN ('kryphocron', 'umbrae', 'umbrae_private')),
  question   text,
  options    jsonb NOT NULL,
  ends_at    timestamptz NOT NULL,
  created_at timestamptz NOT NULL,
  first_seen timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX private_inline_polls_author ON private_inline_polls (author_did);

ALTER TABLE private_posts ADD COLUMN poll jsonb;

CREATE TABLE private_umbrae_poll_votes (
  poll_uri   text NOT NULL,
  voter      text NOT NULL,
  option     smallint NOT NULL,
  counted_at timestamptz NOT NULL,
  PRIMARY KEY (poll_uri, voter)
);
CREATE INDEX private_umbrae_poll_votes_voter ON private_umbrae_poll_votes (voter);

CREATE INDEX private_space_records_poll_votes ON private_space_records (rkey)
  WHERE collection = 'app.nearhorizon.poll.vote';
