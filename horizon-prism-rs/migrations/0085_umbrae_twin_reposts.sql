-- A kryphocron moderation service's role also takes hidden reposts: a
-- `tools.umbrae.repost` in a `tools.umbrae.space`, beside hidden posts.
-- Its labels on them apply as on kryphocron records; a public service's do not.
CREATE OR REPLACE VIEW enforced_labels AS
  SELECT subject, val FROM labels WHERE val IN ('!takedown', '!hide')
  UNION ALL
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND (m.role = 'kryphocron') = (left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.' OR (split_part(e.uri, '/', 4) = 'space' AND split_part(e.uri, '/', 5) = 'tools.umbrae.space' AND split_part(e.uri, '/', 8) IN ('tools.umbrae.post', 'tools.umbrae.repost')))
    AND (   (e.val = '!takedown')
         OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:')
         OR (e.val = '!hide'    AND left(e.uri, 5) = 'at://'));
