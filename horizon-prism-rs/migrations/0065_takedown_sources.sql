-- Who took each takedown down. `sources` holds the bound services whose
-- verified `!takedown`, in force, the reconcile applied to the row since it
-- last entered `removing`: a service that negates, or whose label expires,
-- stays in it until the next cycle. A moderation service reads the restore
-- state only of a row whose `sources` names it.
--
-- A row entering `removing` again from `restoring`, `restored` or
-- `abandoned` starts a new cycle: the trigger below clears `sources`,
-- whichever release writes the row, and the reconcile then adds the
-- services that hold it now.
--
-- `last_answer` holds, besides the kind of the PDS's latest answer,
-- `refused` (a record whose account is still taken down here) and `failed`
-- (Prism's own step failed).
--
-- The fill: a standing row gets the services whose takedown stands now, by
-- the reconcile's own rule; a restore gets every bound service with a
-- verified `!takedown` row for the subject, negated or not, where nothing
-- has written `sources` yet.
--
-- `IF NOT EXISTS`, `OR REPLACE` and `DROP TRIGGER IF EXISTS` let a database
-- whose migration record was removed to go back to an earlier release
-- upgrade again; a re-run leaves one trigger.
ALTER TABLE takedowns ADD COLUMN IF NOT EXISTS sources text[] NOT NULL DEFAULT '{}';

UPDATE takedowns t SET sources = ARRAY(
  SELECT DISTINCT e.src FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE e.uri = t.subject AND e.val = '!takedown' AND NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND (m.role = 'kryphocron') = (left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.')
  ORDER BY 1)
WHERE t.state IN ('removing', 'active');

UPDATE takedowns t SET sources = ARRAY(
  SELECT DISTINCT e.src FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE e.uri = t.subject AND e.val = '!takedown' AND e.verified
  ORDER BY 1)
WHERE t.state IN ('restoring', 'restored', 'abandoned') AND t.sources = '{}';

CREATE OR REPLACE FUNCTION takedowns_new_cycle() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  NEW.sources := '{}';
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS takedowns_new_cycle ON takedowns;
CREATE TRIGGER takedowns_new_cycle BEFORE UPDATE OF state ON takedowns
  FOR EACH ROW WHEN (NEW.state = 'removing' AND OLD.state IN ('restoring', 'restored', 'abandoned'))
  EXECUTE FUNCTION takedowns_new_cycle();
