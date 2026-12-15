-- Poll notifications: `poll-vote` to a poll's author (one group per poll
-- while unread, counting new voters, naming none), `poll-ending` an hour
-- before the effective end and `poll-ended` at it, to the author and each
-- counted voter, once each.
--
-- - A kryphocron inline poll's go in `private_notifications`, at the
--   post's URI; `poll_voters` is a `poll-vote` row's count.
-- - An Umbrae inline poll's go in `private_umbrae_poll_notifications`, a
--   source of the Umbrae notification feed. A private-tier table.
-- - A poll record's go in `nearhorizon_poll_notifications`, the feed of
--   `app.nearhorizon.poll.listNotifications`, with its own seen time.
-- - `nearhorizon_poll_links`: a public post carrying a strongRef to a poll
--   record by the same account, the first such post per poll; read from
--   the firehose whatever the indexing scope.
-- - `ending_noticed` and `ended_noticed` mark a poll's two sweeps as done.
--   Polls already past either point are marked, so nothing old is sent.
ALTER TABLE private_notifications ADD COLUMN poll_voters integer;

CREATE TABLE private_umbrae_poll_notifications (
  id            bigserial PRIMARY KEY,
  recipient_did text NOT NULL,
  poll_uri      text NOT NULL,
  reason        text NOT NULL,
  is_creator    boolean NOT NULL,
  voter_count   integer,
  indexed_at    timestamptz NOT NULL,
  UNIQUE (recipient_did, poll_uri, reason)
);
CREATE INDEX private_umbrae_poll_notifications_recipient ON private_umbrae_poll_notifications (recipient_did, indexed_at DESC, id DESC);
CREATE INDEX private_umbrae_poll_notifications_poll ON private_umbrae_poll_notifications (poll_uri);

CREATE TABLE nearhorizon_poll_notifications (
  id            bigserial PRIMARY KEY,
  recipient_did text NOT NULL,
  poll_uri      text NOT NULL,
  reason        text NOT NULL,
  is_creator    boolean NOT NULL,
  voter_count   integer,
  indexed_at    timestamptz NOT NULL,
  UNIQUE (recipient_did, poll_uri, reason)
);
CREATE INDEX nearhorizon_poll_notifications_recipient ON nearhorizon_poll_notifications (recipient_did, indexed_at DESC, id DESC);
CREATE INDEX nearhorizon_poll_notifications_poll ON nearhorizon_poll_notifications (poll_uri);

CREATE TABLE nearhorizon_poll_notification_seen (did text PRIMARY KEY, seen_at timestamptz NOT NULL);

CREATE TABLE nearhorizon_poll_links (
  poll_uri  text PRIMARY KEY,
  post_uri  text NOT NULL,
  did       text NOT NULL,
  linked_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX nearhorizon_poll_links_post ON nearhorizon_poll_links (post_uri);
CREATE INDEX nearhorizon_poll_links_did ON nearhorizon_poll_links (did);

ALTER TABLE nearhorizon_polls ADD COLUMN ending_noticed boolean NOT NULL DEFAULT false, ADD COLUMN ended_noticed boolean NOT NULL DEFAULT false;
ALTER TABLE private_inline_polls ADD COLUMN ending_noticed boolean NOT NULL DEFAULT false, ADD COLUMN ended_noticed boolean NOT NULL DEFAULT false;
UPDATE nearhorizon_polls SET ending_noticed = true WHERE closed_at IS NOT NULL OR ends_at - interval '1 hour' <= now();
UPDATE nearhorizon_polls SET ended_noticed = true WHERE LEAST(ends_at, COALESCE(closed_at, ends_at)) <= now();
UPDATE private_inline_polls SET ending_noticed = true WHERE closed_at IS NOT NULL OR ends_at - interval '1 hour' <= now();
UPDATE private_inline_polls SET ended_noticed = true WHERE LEAST(ends_at, COALESCE(closed_at, ends_at)) <= now();
CREATE INDEX nearhorizon_polls_unnoticed ON nearhorizon_polls (ends_at) WHERE NOT ended_noticed;
CREATE INDEX private_inline_polls_unnoticed ON private_inline_polls (ends_at) WHERE NOT ended_noticed;
