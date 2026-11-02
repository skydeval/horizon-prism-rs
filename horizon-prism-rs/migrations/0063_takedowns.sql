-- The takedowns a moderation service applies (`moderation.services`): each
-- subject (a DID, or an at-URI, as labelled) whose `!takedown` this Prism
-- removed or is removing, and each whose removal is being undone. One table
-- is both the applied set and its work queue.
--
-- `state`:
--   removing   the label stands; its copy is being deleted.
--   active     the label stands; the copy is gone, and it is refused.
--   restoring  the label went; the subject is being fetched again.
--   restored   the fetch finished (`last_answer` says how).
--   abandoned  the fetch gave up on the PDS (`last_error` says why).
-- The rows in `removing` or `active` are the set the writers refuse.
--
-- `turn` is raised on every change of state, so a worker's finishing write
-- matches only the state it worked on. `changed_at` is when the state last
-- changed; `updated_at` when the row was last written. `waiting_since` is
-- the first answer of the current fetch that said to wait (the PDS still
-- takes the subject down, or answers a plain not-found). `last_answer` is
-- the kind of the PDS's latest answer. `restored` and `abandoned` rows are
-- kept 7 days.
--
-- `IF NOT EXISTS` lets a database whose migration record was removed to go
-- back to an earlier release upgrade again.
CREATE TABLE IF NOT EXISTS takedowns (
  subject       text        PRIMARY KEY,
  state         text        NOT NULL CHECK (state IN ('removing', 'active', 'restoring', 'restored', 'abandoned')),
  turn          integer     NOT NULL DEFAULT 0,
  changed_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),
  attempts      integer     NOT NULL DEFAULT 0,
  not_before    timestamptz NOT NULL DEFAULT now(),
  last_error    text,
  last_answer   text,
  waiting_since timestamptz
);
CREATE INDEX IF NOT EXISTS takedowns_work ON takedowns (not_before) WHERE state IN ('removing', 'restoring');
