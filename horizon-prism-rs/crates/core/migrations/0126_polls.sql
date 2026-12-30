-- Polls (`app.nearhorizon.poll`, public) and their votes
-- (`app.nearhorizon.poll.vote`, in each voter's only-me Umbrae space).
--
-- - `nearhorizon_polls`: each poll record read from its author's PDS, at
--   its latest valid version while it runs. `options` holds
--   `{text, removed?}` objects in index order. `closed_at` is the
--   effective early close and `ends_at` the effective end: neither before
--   the last time the poll was seen open (`open_seen_at`). `edited_at` is
--   the sighting of the latest version that changed anything.
--   `multi_select` and `result_visibility` are fixed at the first sighting.
--   `fetched_at` is the last read.
-- - `private_inline_polls`: the same for a poll carried inline by a
--   kryphocron or Umbrae post under the `app.nearhorizon.poll` key, at the
--   post's poll address. `tier` says whose read rule decides who may see
--   it. A private-tier table.
-- - `private_posts.poll`: a kryphocron post's inline poll, served with
--   the post as its fronters are: its latest valid value.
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
  edited_at    timestamptz,
  multi_select boolean NOT NULL DEFAULT false,
  result_visibility text NOT NULL DEFAULT 'afterVote',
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
  closed_at  timestamptz,
  created_at timestamptz NOT NULL,
  open_seen_at timestamptz NOT NULL,
  edited_at  timestamptz,
  multi_select boolean NOT NULL DEFAULT false,
  result_visibility text NOT NULL DEFAULT 'afterVote',
  first_seen timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX private_inline_polls_author ON private_inline_polls (author_did);

ALTER TABLE private_posts ADD COLUMN poll jsonb;

CREATE TABLE private_umbrae_poll_votes (
  poll_uri   text NOT NULL,
  voter      text NOT NULL,
  options    smallint[] NOT NULL,
  counted_at timestamptz NOT NULL,
  PRIMARY KEY (poll_uri, voter)
);
CREATE INDEX private_umbrae_poll_votes_voter ON private_umbrae_poll_votes (voter);

CREATE INDEX private_space_records_poll_votes ON private_space_records (rkey)
  WHERE collection = 'app.nearhorizon.poll.vote';
