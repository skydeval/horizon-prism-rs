-- Labels from the moderation services this Prism subscribes to
-- (`moderation.services`), the services bound at the last start, and the
-- labels the moderation gate enforces.
--
-- `external_labels` holds each (source, subject, CID, value)'s net state:
-- a negation replaces the row it negates. Subjects are kept as published
-- (a DID or an at-URI), so a label that arrives before its record still
-- applies when the record comes. `seq` is the stream position that wrote
-- the row and `generation` counts the source's sequence restarts; the
-- newest row is decided by `(generation, seq)`. A label whose signature
-- did not verify is kept with `verified = false` and never applies.
-- `received_at` is when the row was last written.
--
-- `moderation_sources` is set to the configured services at each start.
-- Rows of a source that is no longer configured are kept, and stop
-- applying.
--
-- `enforced_labels` is what the gate reads: the operator's own `!takedown`
-- and `!hide`, and the active, verified labels of the bound services, with
-- `!suspend` on an account read as `!takedown`. `IF NOT EXISTS` and `OR
-- REPLACE` let a database whose migration record was removed to go back to
-- an earlier release upgrade again.
CREATE TABLE IF NOT EXISTS external_labels (
  src         text        NOT NULL,
  uri         text        NOT NULL,
  cid         text        NOT NULL DEFAULT '',
  val         text        NOT NULL,
  neg         boolean     NOT NULL,
  cts         timestamptz NOT NULL,
  exp         timestamptz,
  sig         bytea,
  verified    boolean     NOT NULL,
  seq         bigint      NOT NULL,
  generation  integer     NOT NULL DEFAULT 0,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (src, uri, cid, val)
);
CREATE INDEX IF NOT EXISTS external_labels_uri ON external_labels (uri) WHERE NOT neg AND verified;

CREATE TABLE IF NOT EXISTS moderation_sources (
  did      text        PRIMARY KEY,
  added_at timestamptz NOT NULL DEFAULT now()
);

CREATE OR REPLACE VIEW enforced_labels AS
  SELECT subject, val FROM labels WHERE val IN ('!takedown', '!hide')
  UNION ALL
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND (   (e.val = '!takedown')
         OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:')
         OR (e.val = '!hide'    AND left(e.uri, 5) = 'at://'));
