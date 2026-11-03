-- One lossless value per stored kryphocron post, checked against its CID,
-- and the queue that fetches it from the author's PDS when the form it
-- arrived in cannot be checked.
--
-- `record` is the value as ATProto JSON (`$bytes`, `$link`), uncompressed:
-- a 0x00 byte, then the text. It is written only once it re-encodes to
-- `cid`, and `record_ok` says so. `cid_at` is when the row's CID became
-- current; a row stored before this migration takes its first index time.
--
-- The three listing indexes gain their order and the URI as a tie key.
--
-- `private_value_repairs` holds a row for each post whose value is not
-- verified, for the CID wanted. Any delete of the post takes its row with
-- it. The fill queues every post with no verified value.
--
-- The public tables that keep their record gain `updated_at`: when the
-- row's CID last changed, NULL until it does.
--
-- The trigger keeps a value from outliving its CID whichever release writes
-- the row: an update that changes `cid` but not `record` clears the value
-- and moves `cid_at`.
--
-- `IF NOT EXISTS`, `IF EXISTS` and `OR REPLACE` let a database whose
-- migration record was removed to go back to an earlier release upgrade
-- again; the fill then also queues the posts that release wrote.
ALTER TABLE private_posts
  ADD COLUMN IF NOT EXISTS record    bytea,
  ADD COLUMN IF NOT EXISTS record_ok boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS cid_at    timestamptz;
UPDATE private_posts SET cid_at = indexed_at WHERE cid_at IS NULL;
ALTER TABLE private_posts
  ALTER COLUMN cid_at SET NOT NULL,
  ALTER COLUMN cid_at SET DEFAULT now(),
  ALTER COLUMN record SET STORAGE EXTERNAL;

DROP INDEX IF EXISTS private_posts_author, private_posts_parent, private_posts_quote;
CREATE INDEX private_posts_author ON private_posts (author_did, created_at DESC, uri DESC);
CREATE INDEX private_posts_parent ON private_posts (reply_parent_uri, created_at DESC, uri DESC);
CREATE INDEX private_posts_quote  ON private_posts (quote_uri, created_at DESC, uri DESC) WHERE quote_uri IS NOT NULL;

CREATE TABLE IF NOT EXISTS private_value_repairs (
  uri        text        PRIMARY KEY REFERENCES private_posts (uri) ON DELETE CASCADE,
  cid        text        NOT NULL,
  attempts   integer     NOT NULL DEFAULT 0,
  not_before timestamptz NOT NULL DEFAULT now(),
  last_error text,
  gave_up_at timestamptz
);
CREATE INDEX IF NOT EXISTS private_value_repairs_due ON private_value_repairs (not_before) WHERE gave_up_at IS NULL;
INSERT INTO private_value_repairs (uri, cid) SELECT uri, cid FROM private_posts WHERE NOT record_ok
ON CONFLICT (uri) DO UPDATE SET cid = EXCLUDED.cid, attempts = 0, not_before = now(), last_error = NULL, gave_up_at = NULL
  WHERE private_value_repairs.cid IS DISTINCT FROM EXCLUDED.cid;

CREATE OR REPLACE FUNCTION private_posts_cid_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.cid_at := now();
  IF NEW.record IS NOT DISTINCT FROM OLD.record THEN
    NEW.record := NULL;
    NEW.record_ok := false;
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS private_posts_cid_changed ON private_posts;
CREATE TRIGGER private_posts_cid_changed BEFORE UPDATE OF cid ON private_posts
  FOR EACH ROW WHEN (NEW.cid IS DISTINCT FROM OLD.cid)
  EXECUTE FUNCTION private_posts_cid_changed();

ALTER TABLE posts                  ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE lists                  ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE starter_packs          ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE threadgates            ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE postgates              ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE nearhorizon_poll_posts ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE labeler_services       ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE actor_self_records     ADD COLUMN IF NOT EXISTS updated_at timestamptz;
ALTER TABLE actors                 ADD COLUMN IF NOT EXISTS updated_at timestamptz;
