-- Umbrae private accounts (umbrae-private-accounts v1): an owner's private
-- space (tools.umbrae.private at self) held as its own kind, its records
-- under words of their own so no hidden-post read serves them, the owners
-- registered here, follow requests, and the blobs the records name.
ALTER TABLE private_spaces DROP CONSTRAINT IF EXISTS private_spaces_kind_check;
ALTER TABLE private_spaces ADD CONSTRAINT private_spaces_kind_check
  CHECK (kind IN ('group', 'only_me', 'labeler', 'community', 'everyone', 'profile', 'private'));

ALTER TABLE private_space_records DROP CONSTRAINT IF EXISTS private_space_records_checked_check;
ALTER TABLE private_space_records ADD CONSTRAINT private_space_records_checked_check
  CHECK (checked IN ('post', 'like', 'group', 'bookmark', 'repost', 'list', 'listitem', 'exemption',
                     'profile', 'follow', 'threadgate', 'postgate', 'feed', 'list_subscription',
                     'label', 'labeler_profile', 'labeler_policies', 'labeler_reasons', 'labeler_audience',
                     'pa_post', 'pa_like', 'pa_repost', 'pa_threadgate', 'pa_postgate', 'pa_rules',
                     'other', 'invalid', 'withheld'));

-- In-boundary interactions by their subject, and quotes.
CREATE INDEX IF NOT EXISTS private_space_records_pa_subject ON private_space_records (space_id, reply_parent)
  WHERE checked IN ('pa_post', 'pa_like', 'pa_repost');
CREATE INDEX IF NOT EXISTS private_space_records_pa_quote ON private_space_records (space_id, quote)
  WHERE checked = 'pa_post';

CREATE TABLE IF NOT EXISTS private_umbrae_private_accounts (
  did           text PRIMARY KEY,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS private_umbrae_follow_requests (
  owner_did     text NOT NULL,
  requester_did text NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (owner_did, requester_did)
);
CREATE INDEX IF NOT EXISTS private_umbrae_follow_requests_requester ON private_umbrae_follow_requests (requester_did);

CREATE TABLE IF NOT EXISTS private_umbrae_private_blobs (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  cid        text NOT NULL,
  mime       text,
  PRIMARY KEY (space_id, repo, collection, rkey, cid),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS private_umbrae_private_blobs_cid ON private_umbrae_private_blobs (repo, cid);
