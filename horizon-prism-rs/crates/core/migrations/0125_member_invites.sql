-- Member invites: members earn invite codes over time and hand them out; a
-- redeemed code makes its user a member (`members.source` 'invite', plain
-- text, so no constraint changes). Who invited whom is kept, with the
-- operator's actions and the sanctions that count against an inviter.
--
-- - `invite_codes`: one code each, single-use, with an expiry. Spent when
--   used or invalidated; given back to its owner when it expires unused
--   (`credited_at`). Never both used and credited.
-- - `member_invites`: one row per redemption, keyed by the code: the
--   membership it created (`member_added_at`) and when that membership
--   ended. Kept after either account leaves.
-- - `member_invite_rights`: a member's allowance (`bank`, `bank_at`, the
--   membership it belongs to in `bank_epoch`), and whether inviting is off
--   for them. Kept when they leave, so a disable holds if they rejoin.
-- - `member_invite_events`: sanctions as they happen, for the counts.
-- - `member_invite_actions`: the operator's invite actions, kept as long as
--   lineage; never counted as a sanction.
-- - `invite_instance`: one row; when inviting was first turned on.
CREATE TABLE invite_codes (
  code text PRIMARY KEY,
  owner_did text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL,
  used_by text,
  used_at timestamptz,
  invalidated_at timestamptz,
  invalidated_by text,
  credited_at timestamptz
);
CREATE INDEX invite_codes_owner ON invite_codes (owner_did);
CREATE INDEX invite_codes_used_by ON invite_codes (used_by);
CREATE INDEX invite_codes_open_expiry ON invite_codes (expires_at)
  WHERE used_by IS NULL AND invalidated_at IS NULL AND credited_at IS NULL;

CREATE TABLE member_invites (
  code text PRIMARY KEY REFERENCES invite_codes (code),
  did text NOT NULL,
  invited_by text NOT NULL,
  redeemed_at timestamptz NOT NULL,
  member_added_at timestamptz NOT NULL,
  ended_at timestamptz,
  handle_at_redeem text,
  account_deleted_at timestamptz,
  inviter_deleted_at timestamptz
);
CREATE INDEX member_invites_did ON member_invites (did);
CREATE INDEX member_invites_invited_by ON member_invites (invited_by);

CREATE TABLE member_invite_rights (
  did text PRIMARY KEY,
  disabled_at timestamptz,
  disabled_by text,
  disabled_auto boolean NOT NULL DEFAULT false,
  note text,
  bank integer NOT NULL DEFAULT 0,
  bank_at timestamptz,
  bank_epoch timestamptz,
  auto_baseline integer NOT NULL DEFAULT 0
);

CREATE TABLE member_invite_events (
  id bigserial PRIMARY KEY,
  did text NOT NULL,
  kind text NOT NULL,                     -- removed|denied|taken_down|umbrae_banned
  at timestamptz NOT NULL DEFAULT now(),
  by text
);
CREATE INDEX member_invite_events_did_at ON member_invite_events (did, at);

CREATE TABLE member_invite_actions (
  id bigserial PRIMARY KEY,
  did text NOT NULL,
  kind text NOT NULL,                     -- disabled|enabled|auto_disabled|granted|invalidated|branch_disabled|removed_not_sanction
  at timestamptz NOT NULL DEFAULT now(),
  by text,
  detail text
);
CREATE INDEX member_invite_actions_did_at ON member_invite_actions (did, at);

CREATE TABLE invite_instance (
  id boolean PRIMARY KEY DEFAULT true CHECK (id),
  first_enabled_at timestamptz
);
INSERT INTO invite_instance (id) VALUES (true);
