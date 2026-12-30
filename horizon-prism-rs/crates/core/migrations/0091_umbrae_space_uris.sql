-- Umbrae v0.5.0: space URIs take the `at:space/` form,
--   at:space/{did}/{type}/{skey}[/{author}/{collection}/{rkey}],
-- in place of at://{did}/space/{type}/{skey}[/…]. Every stored space URI
-- Prism wrote or keyed by is rewritten here, as `upgrade_legacy` does: a
-- whole value of the old 4- or 7-segment shape with a DID authority has
-- its `at://{did}/space/` replaced by `at:space/{did}/`; anything else
-- (public at-URIs, DIDs, the new form) is left as it is.
--
-- Record values (`private_space_records.value`) are the authors' bytes,
-- hashed to their CIDs: they are never rewritten, and their old-form refs
-- are read as the new form instead. Labels' signatures are over the label
-- as published and are not checked again; only the subject column moves.
CREATE OR REPLACE FUNCTION umbrae_v050_uri(u text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN u ~ '^at://did:[^/]+/space/[^/]+/[^/]+(/[^/]+/[^/]+/[^/]+)?$'
              THEN regexp_replace(u, '^at://(did:[^/]+)/space/', 'at:space/\1/')
              ELSE u END
$$;

CREATE OR REPLACE FUNCTION umbrae_v050_uris(a text[]) RETURNS text[] LANGUAGE sql IMMUTABLE AS $$
  SELECT COALESCE(array_agg(umbrae_v050_uri(x) ORDER BY i), '{}') FROM unnest(a) WITH ORDINALITY AS t(x, i)
$$;

-- The private tier.
UPDATE private_spaces SET uri = umbrae_v050_uri(uri) WHERE uri LIKE 'at://%/space/%';
UPDATE private_space_records SET
    uri          = umbrae_v050_uri(uri),
    reply_root   = umbrae_v050_uri(reply_root),
    reply_parent = umbrae_v050_uri(reply_parent),
    quote        = umbrae_v050_uri(quote)
  WHERE uri LIKE 'at://%/space/%' OR reply_root LIKE 'at://%/space/%'
     OR reply_parent LIKE 'at://%/space/%' OR quote LIKE 'at://%/space/%';
UPDATE private_space_mentions SET uri = umbrae_v050_uri(uri) WHERE uri LIKE 'at://%/space/%';
UPDATE private_space_labels SET uri = umbrae_v050_uri(uri) WHERE uri LIKE 'at://%/space/%';
UPDATE private_umbrae_threadgates SET post_uri = umbrae_v050_uri(post_uri), hidden = umbrae_v050_uris(hidden)
  WHERE post_uri LIKE 'at://%/space/%' OR array_to_string(hidden, ' ') LIKE '%at://%/space/%';
UPDATE private_umbrae_postgates SET post_uri = umbrae_v050_uri(post_uri), detached = umbrae_v050_uris(detached)
  WHERE post_uri LIKE 'at://%/space/%' OR array_to_string(detached, ' ') LIKE '%at://%/space/%';

-- Labels and takedowns of Umbrae posts and reposts.
UPDATE labels SET subject = umbrae_v050_uri(subject) WHERE subject LIKE 'at://%/space/%';
UPDATE external_labels SET uri = umbrae_v050_uri(uri) WHERE uri LIKE 'at://%/space/%';
UPDATE takedowns SET subject = umbrae_v050_uri(subject) WHERE subject LIKE 'at://%/space/%';

DROP FUNCTION umbrae_v050_uris(text[]);
DROP FUNCTION umbrae_v050_uri(text);

-- The author segment of a space record URI is now the fifth.
DROP INDEX IF EXISTS private_space_records_parent_author;
CREATE INDEX private_space_records_parent_author ON private_space_records
  (split_part(reply_parent, '/', 5), checked, first_at DESC, uri COLLATE "C" DESC) WHERE checked IN ('post', 'like', 'repost');
DROP INDEX IF EXISTS private_space_records_quote_author;
CREATE INDEX private_space_records_quote_author ON private_space_records
  (split_part(quote, '/', 5), first_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post' AND quote IS NOT NULL;

-- An Umbrae post or repost in the new form, for the role binding and the
-- `!hide` rule.
CREATE OR REPLACE VIEW enforced_labels AS
  SELECT subject, val FROM labels WHERE val IN ('!takedown', '!hide')
  UNION ALL
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND ((m.role = 'kryphocron') = ((left(e.uri, 5) = 'at://' AND left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.') OR (left(e.uri, 9) = 'at:space/' AND split_part(e.uri, '/', 3) = 'tools.umbrae.space' AND split_part(e.uri, '/', 6) IN ('tools.umbrae.post', 'tools.umbrae.repost'))))
    AND (   (e.val = '!takedown')
         OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:')
         OR (e.val = '!hide'    AND (left(e.uri, 5) = 'at://' OR left(e.uri, 9) = 'at:space/')));
