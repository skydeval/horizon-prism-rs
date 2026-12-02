-- Whether a community invitation names its inviting moderator to the
-- invited account. Off unless the moderator asks for it at `invite`.
ALTER TABLE private_umbrae_community_invites ADD COLUMN IF NOT EXISTS name_inviter boolean NOT NULL DEFAULT false;
