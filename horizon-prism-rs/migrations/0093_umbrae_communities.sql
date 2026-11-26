-- Umbrae v0.7.2 communities (umbrae-communities design): community and
-- everyone spaces are held; feeds and list subscriptions are their own
-- words; communities managed here and their members are Prism data.
ALTER TABLE private_spaces DROP CONSTRAINT IF EXISTS private_spaces_kind_check;
ALTER TABLE private_spaces ADD CONSTRAINT private_spaces_kind_check
  CHECK (kind IN ('group', 'only_me', 'labeler', 'community', 'everyone'));
UPDATE private_spaces SET kind = 'community' WHERE kind = 'group' AND uri LIKE 'at:space/%/tools.umbrae.space/community';
UPDATE private_spaces SET kind = 'everyone' WHERE kind = 'group' AND uri LIKE 'at:space/%/tools.umbrae.space/everyone';

ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'other', 'invalid', 'withheld'));

-- A community this Prism manages: its account, its space, how one joins,
-- its labeler, the community account's sealed session, whether its public
-- declaration is written, and where linking stands.
CREATE TABLE IF NOT EXISTS private_umbrae_communities (
  id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  did            text NOT NULL UNIQUE,
  space_uri      text NOT NULL UNIQUE,
  join_mode      text NOT NULL DEFAULT 'request' CHECK (join_mode IN ('open', 'request', 'invite')),
  labeler_did    text,
  sealed_session bytea,
  listed         boolean NOT NULL DEFAULT true,
  state          text NOT NULL DEFAULT 'linking' CHECK (state IN ('linking', 'live', 'unlinked')),
  last_error     text,
  created_at     timestamptz NOT NULL DEFAULT now()
);

-- Its members, requests, invitations and removals.
CREATE TABLE IF NOT EXISTS private_umbrae_community_members (
  community_id bigint NOT NULL REFERENCES private_umbrae_communities (id) ON DELETE CASCADE,
  did          text NOT NULL,
  role         text NOT NULL DEFAULT 'member' CHECK (role IN ('member', 'moderator')),
  state        text NOT NULL CHECK (state IN ('member', 'requested', 'invited', 'removed')),
  since        timestamptz NOT NULL DEFAULT now(),
  by_did       text,
  PRIMARY KEY (community_id, did)
);
CREATE INDEX IF NOT EXISTS private_umbrae_community_members_did ON private_umbrae_community_members (did);
CREATE INDEX IF NOT EXISTS private_umbrae_community_members_page ON private_umbrae_community_members (community_id, state, since DESC, did);

-- removeWriter calls still to make, with their backoff.
CREATE TABLE IF NOT EXISTS private_umbrae_community_removals (
  community_id    bigint NOT NULL REFERENCES private_umbrae_communities (id) ON DELETE CASCADE,
  did             text NOT NULL,
  due_at          timestamptz NOT NULL DEFAULT now(),
  tries           integer NOT NULL DEFAULT 0,
  last_error_word text,
  PRIMARY KEY (community_id, did)
);

-- Who delegated a managed space Prism doesn't manage: they may read it.
CREATE TABLE IF NOT EXISTS private_umbrae_space_readers (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  did      text NOT NULL,
  at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (space_id, did)
);
