-- Umbrae v0.4.2 (umbrae-sync amendment A-149): the hidden profile, hidden
-- follows, thread gates and post gates are held; gate rules and personal
-- list items are derived for view-time enforcement.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'other', 'invalid', 'withheld'));

-- Hidden follows by subject: the gate's followingRule, getFollows.
CREATE INDEX IF NOT EXISTS private_space_records_follow ON private_space_records (reply_parent, space_id) WHERE checked = 'follow';

-- A threadgate's rules, derived at apply; gone with its record.
CREATE TABLE IF NOT EXISTS private_umbrae_threadgates (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  post_uri   text NOT NULL,
  has_allow  boolean NOT NULL,
  mention    boolean NOT NULL DEFAULT false,
  following  boolean NOT NULL DEFAULT false,
  follower   boolean NOT NULL DEFAULT false,
  lists      text[] NOT NULL DEFAULT '{}',
  hidden     text[] NOT NULL DEFAULT '{}',
  PRIMARY KEY (space_id, repo, collection, rkey),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS private_umbrae_threadgates_post ON private_umbrae_threadgates (post_uri);

-- A postgate's rules, derived at apply; gone with its record.
CREATE TABLE IF NOT EXISTS private_umbrae_postgates (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  post_uri   text NOT NULL,
  disabled   boolean NOT NULL,
  detached   text[] NOT NULL DEFAULT '{}',
  PRIMARY KEY (space_id, repo, collection, rkey),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS private_umbrae_postgates_post ON private_umbrae_postgates (post_uri);

-- An owner's personal-list items (any purpose), for the gate's listRule;
-- recomputed with the blocks on every apply of the only-me space.
CREATE TABLE IF NOT EXISTS private_umbrae_list_items (
  space_id  bigint NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  owner     text NOT NULL,
  list_rkey text NOT NULL,
  subject   text NOT NULL,
  PRIMARY KEY (owner, list_rkey, subject)
);
CREATE INDEX IF NOT EXISTS private_umbrae_list_items_subject ON private_umbrae_list_items (subject);
CREATE INDEX IF NOT EXISTS private_umbrae_list_items_space ON private_umbrae_list_items (space_id);
