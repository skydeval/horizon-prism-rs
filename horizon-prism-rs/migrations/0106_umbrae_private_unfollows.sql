-- Umbrae v0.10.7: a follower unfollows a private account at its serving app.
-- Prism's own order of events: one sequence for the request that ends an
-- unfollow and each approval's first sighting, never createdAt or a key.
CREATE SEQUENCE IF NOT EXISTS private_umbrae_private_order;

-- `account` unfollowed `owner`. `requested` NULL: the unfollow stands, so
-- none of the owner's approvals of the account count. Set: the account
-- requested again at that point in the order, and only approvals first
-- seen after it count.
CREATE TABLE IF NOT EXISTS private_umbrae_unfollows (
  owner_did   text NOT NULL,
  account_did text NOT NULL,
  requested   bigint,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (owner_did, account_did)
);

-- The first sighting of each owner's approval in its private space, taken
-- when the sync first stores the row. Gone with the row, so a record that
-- leaves a sync and comes back is seen afresh.
CREATE TABLE IF NOT EXISTS private_umbrae_approval_sightings (
  space_id   bigint NOT NULL,
  repo       text NOT NULL,
  collection text NOT NULL,
  rkey       text NOT NULL,
  seen       bigint NOT NULL,
  PRIMARY KEY (space_id, repo, collection, rkey),
  FOREIGN KEY (space_id, repo, collection, rkey) REFERENCES private_space_records (space_id, repo, collection, rkey) ON DELETE CASCADE
);
