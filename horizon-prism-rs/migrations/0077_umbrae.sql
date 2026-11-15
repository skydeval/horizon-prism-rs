-- Umbrae: hidden-post groups, only-me spaces and private labeler groups,
-- synced with members' delegations and Prism's own reader account. Every
-- table here is a private-tier table: only src/private_tier/umbrae/ names
-- them. Ids are local; nothing outside these tables names a space by URI.

-- One row per space Prism knows.
CREATE TABLE private_spaces (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  uri           text NOT NULL UNIQUE,
  authority     text NOT NULL,
  kind          text NOT NULL CHECK (kind IN ('group', 'only_me', 'labeler')),
  policy_ok     boolean NOT NULL DEFAULT false,
  deleted       boolean NOT NULL DEFAULT false,
  cursor        jsonb,
  sealed_cred   bytea,
  cred_expires  timestamptz,
  cred_issued   timestamptz,
  sealed_notify bytea,
  pending       boolean NOT NULL DEFAULT false,
  pending_by    text,
  in_flight     integer NOT NULL DEFAULT 0,
  synced_at     timestamptz,
  failing_since timestamptz,
  refresh_failing_since timestamptz,
  first_seen    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX private_spaces_authority ON private_spaces (authority);

-- Every synced record, whatever it checked as.
CREATE TABLE private_space_records (
  space_id   bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  uri        text NOT NULL,
  cid        text NOT NULL,
  value      bytea NOT NULL,
  checked    text NOT NULL CHECK (checked IN ('post', 'like', 'group', 'label', 'labeler_profile',
                                              'labeler_policies', 'labeler_reasons', 'labeler_audience',
                                              'other', 'invalid', 'withheld')),
  created_at timestamptz,
  reply_root   text,
  reply_parent text,
  stored_at  timestamptz NOT NULL DEFAULT now(),
  cid_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (space_id, repo, collection, rkey)
);
CREATE INDEX private_space_records_author ON private_space_records (repo, created_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post';
CREATE INDEX private_space_records_feed ON private_space_records (space_id, created_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post';
CREATE INDEX private_space_records_parent ON private_space_records (reply_parent, created_at DESC, uri COLLATE "C" DESC) WHERE checked = 'post';
CREATE INDEX private_space_records_uri ON private_space_records (uri);

-- DIDs whose account is deleted: their records are never stored again.
CREATE TABLE private_space_gone (
  did     text PRIMARY KEY,
  gone_at timestamptz NOT NULL DEFAULT now()
);

-- The member list as the authority's repo publishes it.
CREATE TABLE private_space_members (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  did      text NOT NULL,
  can_read  boolean NOT NULL,
  can_write boolean NOT NULL,
  PRIMARY KEY (space_id, did)
);
CREATE INDEX private_space_members_did ON private_space_members (did) WHERE can_read;

-- Writers' account status as last checked.
CREATE TABLE private_space_writers (
  did        text PRIMARY KEY,
  status     text NOT NULL,
  checked_at timestamptz NOT NULL,
  deletion_suspect_at  timestamptz,
  deletion_suspect_src text
);

-- Labels in effect from labeler groups, with their verification.
CREATE TABLE private_space_labels (
  space_id bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  rkey     text NOT NULL,
  uri      text NOT NULL,
  cid      text,
  val      text NOT NULL,
  cts      timestamptz NOT NULL,
  exp      timestamptz,
  audience text,
  verified boolean NOT NULL,
  PRIMARY KEY (space_id, rkey)
);
CREATE INDEX private_space_labels_uri ON private_space_labels (uri) WHERE verified;

-- Delegation asks outstanding: one viewer asked per due space at a time.
CREATE TABLE private_space_asks (
  space_id bigint PRIMARY KEY REFERENCES private_spaces (id) ON DELETE CASCADE,
  asked    text NOT NULL,
  until_at timestamptz NOT NULL
);

-- Kryphocron posts' listings by author and by reply parent, in byte order,
-- so they merge with hidden posts' listings tie for tie.
CREATE INDEX IF NOT EXISTS private_posts_author_c ON private_posts (author_did, created_at DESC, uri COLLATE "C" DESC);
CREATE INDEX IF NOT EXISTS private_posts_reply_parent_c ON private_posts (reply_parent_uri, created_at DESC, uri COLLATE "C" DESC);

-- The Aster log: `hidden` rows are reads of hidden posts, their subject the
-- opaque `hidden:<space id>:<digest>`; `granted_by` is the list that made
-- the caller a Reveal holder (null: the label service's or the settings').
ALTER TABLE aster_views ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'post' CHECK (kind IN ('post', 'hidden'));
ALTER TABLE aster_views ADD COLUMN IF NOT EXISTS granted_by bigint;
