-- Umbrae v0.9.0: in-space labels (com.atproto.label.record), held under a
-- word of their own, the subject in reply_parent.
ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'pa_post', 'pa_like', 'pa_repost', 'pa_threadgate', 'pa_postgate', 'pa_rules', 'pa_approval',
                     'space_label', 'other', 'invalid', 'withheld'));

-- Each space's in-space labels in effect (current_space_labels), from every
-- writer, re-derived at each apply. Whether one shows is decided when it is
-- read: the writer a label writer there, trusted by the viewer or Prism.
CREATE TABLE private_umbrae_space_labels (
  space_id bigint      NOT NULL REFERENCES private_spaces (id) ON DELETE CASCADE,
  writer   text        NOT NULL,
  rkey     text        NOT NULL,
  uri      text        NOT NULL,
  cid      text,
  val      text        NOT NULL,
  cts      timestamptz NOT NULL,
  exp      timestamptz,
  PRIMARY KEY (space_id, writer, rkey)
);
CREATE INDEX private_umbrae_space_labels_uri ON private_umbrae_space_labels (uri);

-- A community labeler's account (cairn's listLabelers `writer`): it writes
-- the labeler's labels into community posts and is the community's labeler
-- in getCommunity and checkAccess rule 4a.
ALTER TABLE private_spaces ADD COLUMN labeler_writer text;

-- The labelers Prism configures for everyone spaces: write access there,
-- and their in-space labels trusted for every viewer.
CREATE TABLE private_umbrae_everyone_labelers (
  did      text        PRIMARY KEY,
  added_by text        NOT NULL,
  added_at timestamptz NOT NULL DEFAULT now()
);
