-- tools.umbrae.private.listNotifications, getUnreadCount and updateSeen
-- (Umbrae v0.10.11).

-- A caller's seenAt for these notifications, Unix milliseconds: any caller,
-- a member here or not. Only moves forward.
CREATE TABLE IF NOT EXISTS private_umbrae_private_seen (
  did     text PRIMARY KEY,
  seen_ms bigint NOT NULL
);

-- Whom each post, like and repost held in a private account's space would
-- notify, and why (umbrae::private::notify_targets): one row per record and
-- recipient, written with the record and gone with it. Whether it shows is
-- decided on every read.
CREATE TABLE IF NOT EXISTS private_umbrae_notify_targets (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  recipient  text NOT NULL,
  reason     text NOT NULL,
  subject    text,                 -- as the record names it; none for a mention
  uri        text NOT NULL,
  at_ms      bigint NOT NULL,      -- the earlier of createdAt and the first sighting
  PRIMARY KEY (space_id, repo, collection, rkey, recipient),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS private_umbrae_notify_targets_recipient ON private_umbrae_notify_targets (recipient, at_ms DESC, uri COLLATE "C" DESC);

-- The follow notifications: one row per (owner, account) for each reason,
-- at the time the request was taken (follow-request) or a pending request
-- was resolved by an approval (follow-approved).
CREATE TABLE IF NOT EXISTS private_umbrae_follow_notes (
  owner_did   text NOT NULL,
  account_did text NOT NULL,
  reason      text NOT NULL,
  at          timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (owner_did, account_did, reason)
);
CREATE INDEX IF NOT EXISTS private_umbrae_follow_notes_account ON private_umbrae_follow_notes (account_did, reason);
INSERT INTO private_umbrae_follow_notes (owner_did, account_did, reason, at)
  SELECT owner_did, requester_did, 'follow-request', created_at FROM private_umbrae_follow_requests
  ON CONFLICT DO NOTHING;
