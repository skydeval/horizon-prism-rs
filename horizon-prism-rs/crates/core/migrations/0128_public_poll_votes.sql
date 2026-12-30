-- Public poll votes: an `app.nearhorizon.poll.vote` record in the voter's
-- own repo, for an account without an only-me Umbrae space. Read from the
-- firehose whatever the indexing scope.
--
-- - `nearhorizon_poll_votes_public`: each such record whose key is the
--   derived key of the `app.nearhorizon.poll` record it names, at its
--   latest version. `seen_at` is Prism's first sighting of that version
--   (the on-time rule's arrival). `deleted_at` is the sighting of its
--   delete: a voter with an only-me space keeps counting for a short
--   grace while the record moves there; the row goes after the grace.
-- - A vote in the voter's only-me space, when there is one, is the vote.
CREATE TABLE nearhorizon_poll_votes_public (
  voter      text NOT NULL,
  rkey       text NOT NULL,
  poll_uri   text NOT NULL,
  value      jsonb NOT NULL,
  cid        text NOT NULL,
  seen_at    timestamptz NOT NULL,
  deleted_at timestamptz,
  PRIMARY KEY (voter, rkey)
);
CREATE INDEX nearhorizon_poll_votes_public_poll ON nearhorizon_poll_votes_public (poll_uri);
CREATE INDEX nearhorizon_poll_votes_public_deleted ON nearhorizon_poll_votes_public (deleted_at) WHERE deleted_at IS NOT NULL;
