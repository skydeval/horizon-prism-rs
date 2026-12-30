-- Each bound moderation service's role: `public` (moderation.services)
-- labels accounts and public records; `kryphocron`
-- (moderation.kryphocron_services) labels kryphocron records only, those in
-- a `tools.kryphocron.*` collection. A service's labels apply only to the
-- subjects its role takes; the rest stop applying, and are kept.
--
-- `IF NOT EXISTS` and `OR REPLACE` let a database whose migration record
-- was removed to go back to an earlier release upgrade again; a re-run adds
-- no second constraint.
ALTER TABLE moderation_sources ADD COLUMN IF NOT EXISTS role text NOT NULL DEFAULT 'public'
  CHECK (role IN ('public', 'kryphocron'));

CREATE OR REPLACE VIEW enforced_labels AS
  SELECT subject, val FROM labels WHERE val IN ('!takedown', '!hide')
  UNION ALL
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND (m.role = 'kryphocron') = (left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.')
    AND (   (e.val = '!takedown')
         OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:')
         OR (e.val = '!hide'    AND left(e.uri, 5) = 'at://'));
