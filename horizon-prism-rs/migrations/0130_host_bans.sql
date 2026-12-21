-- Host bans: the operator bans whole servers, domains and address ranges.
--
-- - `host_bans`: one entry per host pattern (`pds.example.social`,
--   `*.example.social`) or address range, with its switches: accounts,
--   connections, links. An entry made from an account ban names the banned
--   account in `source_did` and always expires.
-- - `host_banned_dids`: one row per matching (account, entry, reason);
--   `host_banned_accounts` each banned account once, for the view.
-- - `pds_host_addresses`: each PDS host's addresses, resolved per host.
-- - `caller_addresses`: the addresses an account called Prism from
--   directly, kept only to block them from an account ban.
-- - `returning_accounts`: accounts flagged as a banned account's return.
CREATE TABLE host_bans (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind        text NOT NULL CHECK (kind IN ('host','address')),
  pattern     text NOT NULL,
  net         cidr,
  accounts    boolean NOT NULL,
  connections boolean NOT NULL,
  links       boolean NOT NULL,
  note        text NOT NULL DEFAULT '',
  added_by    text NOT NULL,
  added_at    timestamptz NOT NULL DEFAULT now(),
  expires_at  timestamptz,
  source_did  text,
  -- When the add job last finished matching accounts; NULL while it runs,
  -- so a start resumes it.
  matched_at  timestamptz,
  CHECK (accounts OR connections OR links),
  CHECK ((kind = 'address') = (net IS NOT NULL)),
  CHECK (kind = 'host' OR NOT links)
);
CREATE UNIQUE INDEX host_bans_typed ON host_bans (pattern) WHERE source_did IS NULL;
CREATE UNIQUE INDEX host_bans_from_ban ON host_bans (source_did, pattern) WHERE source_did IS NOT NULL;
CREATE INDEX host_bans_expiry ON host_bans (expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE host_banned_dids (
  did_id  integer NOT NULL REFERENCES dids(id),
  ban_id  bigint  NOT NULL REFERENCES host_bans(id) ON DELETE CASCADE,
  reason  text    NOT NULL CHECK (reason IN ('pds','handle','did_web','pds_address')),
  PRIMARY KEY (did_id, ban_id, reason)
);
CREATE INDEX host_banned_dids_ban ON host_banned_dids (ban_id);

CREATE TABLE host_banned_accounts (
  did     text PRIMARY KEY,
  did_id  integer NOT NULL UNIQUE
);

CREATE TABLE pds_host_addresses (
  host        text PRIMARY KEY,
  addrs       inet[] NOT NULL DEFAULT '{}',
  resolved_at timestamptz,
  failed_at   timestamptz
);

CREATE TABLE caller_addresses (
  did_id     integer NOT NULL REFERENCES dids(id),
  net        cidr    NOT NULL,
  first_seen timestamptz NOT NULL DEFAULT now(),
  last_seen  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (did_id, net)
);
CREATE INDEX caller_addresses_net ON caller_addresses (net);
CREATE INDEX caller_addresses_seen ON caller_addresses (last_seen);

CREATE TABLE returning_accounts (
  did_id       integer NOT NULL REFERENCES dids(id),
  banned_did   text NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('blocked','same_address')),
  seen_at      timestamptz NOT NULL DEFAULT now(),
  dismissed_at timestamptz,
  PRIMARY KEY (did_id, banned_did)
);
CREATE INDEX returning_accounts_banned ON returning_accounts (banned_did);

-- The host a ban matches, as `host_bans::ban_host` reads it: lowercased; a
-- `did:web` id's first segment with `%3A` decoded; scheme, path, user,
-- port and one trailing dot dropped. NULL when nothing is left.
CREATE FUNCTION ban_host_sql(raw text) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
  SELECT NULLIF(
    regexp_replace(
      regexp_replace(
        regexp_replace(
          regexp_replace(
            regexp_replace(
              CASE WHEN lower(btrim(raw)) LIKE 'did:web:%'
                   THEN replace(split_part(substr(lower(btrim(raw)), 9), ':', 1), '%3a', ':')
                   ELSE lower(btrim(raw)) END,
              '^[a-z][a-z0-9+.-]*://', ''),
            '[/?#].*$', ''),
          '^.*@', ''),
        ':[0-9]*$', ''),
      '\.$', ''),
    '')
$$;

-- Every branch as before, each now saying where its row comes from; one
-- more: the accounts a host ban covers, taken down here.
CREATE OR REPLACE VIEW enforced_labels AS
  SELECT subject, val, 'label'::text AS origin FROM labels WHERE val IN ('!takedown', '!hide')
  UNION ALL
  SELECT e.uri, CASE e.val WHEN '!suspend' THEN '!takedown' ELSE e.val END, 'label'::text
  FROM external_labels e JOIN moderation_sources m ON m.did = e.src
  WHERE NOT e.neg AND e.verified
    AND (e.exp IS NULL OR e.exp > now())
    AND ((m.role = 'kryphocron') = ((left(e.uri, 5) = 'at://' AND left(split_part(e.uri, '/', 4), 17) = 'tools.kryphocron.') OR (left(e.uri, 9) = 'at:space/' AND split_part(e.uri, '/', 3) = 'tools.umbrae.space' AND split_part(e.uri, '/', 6) IN ('tools.umbrae.post', 'tools.umbrae.repost'))))
    AND (   (e.val = '!takedown')
         OR (e.val = '!suspend' AND left(e.uri, 4) = 'did:')
         OR (e.val = '!hide'    AND (left(e.uri, 5) = 'at://' OR left(e.uri, 9) = 'at:space/')))
  UNION ALL
  SELECT did, '!takedown'::text, 'host-ban'::text FROM host_banned_accounts;
