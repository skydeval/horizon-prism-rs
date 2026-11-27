-- Umbrae v0.8.0 communities (umbrae-communities v2): a community is a
-- membership kept here, named {app, key}; each writer keeps its records in
-- their own space (a `c-` key). No community account, session or
-- declaration. The member table carries over.

-- Spaces at the old fixed key were never served (the switches were off).
DELETE FROM private_spaces WHERE kind = 'community';
DROP TABLE IF EXISTS private_umbrae_community_removals;
DROP TABLE IF EXISTS private_umbrae_space_readers;

ALTER TABLE private_umbrae_communities ADD COLUMN IF NOT EXISTS key text;
ALTER TABLE private_umbrae_communities ADD COLUMN IF NOT EXISTS name text;
ALTER TABLE private_umbrae_communities ADD COLUMN IF NOT EXISTS description text;
ALTER TABLE private_umbrae_communities ADD COLUMN IF NOT EXISTS default_role text NOT NULL DEFAULT 'reader';
UPDATE private_umbrae_communities SET key = 'community-' || id WHERE key IS NULL;
UPDATE private_umbrae_communities SET name = key WHERE name IS NULL;
ALTER TABLE private_umbrae_communities ALTER COLUMN key SET NOT NULL;
ALTER TABLE private_umbrae_communities ALTER COLUMN name SET NOT NULL;
ALTER TABLE private_umbrae_communities DROP CONSTRAINT IF EXISTS private_umbrae_communities_key_check;
ALTER TABLE private_umbrae_communities ADD CONSTRAINT private_umbrae_communities_key_check CHECK (key ~ '^[a-z0-9][a-z0-9-]{0,62}$');
ALTER TABLE private_umbrae_communities DROP CONSTRAINT IF EXISTS private_umbrae_communities_default_role_check;
ALTER TABLE private_umbrae_communities ADD CONSTRAINT private_umbrae_communities_default_role_check CHECK (default_role IN ('reader', 'writer'));
CREATE UNIQUE INDEX IF NOT EXISTS private_umbrae_communities_key ON private_umbrae_communities (key);
ALTER TABLE private_umbrae_communities DROP COLUMN IF EXISTS did;
ALTER TABLE private_umbrae_communities DROP COLUMN IF EXISTS space_uri;
ALTER TABLE private_umbrae_communities DROP COLUMN IF EXISTS sealed_session;
ALTER TABLE private_umbrae_communities DROP COLUMN IF EXISTS state;
ALTER TABLE private_umbrae_communities DROP COLUMN IF EXISTS last_error;

-- Roles are reader or writer; moderators are a flag. A v1 member read and
-- wrote, so it is a writer; a v1 moderator a writer who moderates.
ALTER TABLE private_umbrae_community_members ADD COLUMN IF NOT EXISTS moderator boolean NOT NULL DEFAULT false;
ALTER TABLE private_umbrae_community_members DROP CONSTRAINT IF EXISTS private_umbrae_community_members_role_check;
UPDATE private_umbrae_community_members SET moderator = true WHERE role = 'moderator';
UPDATE private_umbrae_community_members SET role = 'writer' WHERE role IN ('member', 'moderator');
ALTER TABLE private_umbrae_community_members ALTER COLUMN role SET DEFAULT 'reader';
ALTER TABLE private_umbrae_community_members ADD CONSTRAINT private_umbrae_community_members_role_check CHECK (role IN ('reader', 'writer'));

-- A threadgate in a community space: hidden follows admit nobody.
ALTER TABLE private_umbrae_threadgates ADD COLUMN IF NOT EXISTS community boolean NOT NULL DEFAULT false;
