-- Umbrae v0.11.0 refuses a tools.umbrae.post replying under a public post
-- in every tools.umbrae.space space. The ones Prism held before, by their
-- exact URI and CID, recorded once at the first start on v0.11.0 and served
-- as they were. Rows only go: when the record is deleted or replaced by a
-- new CID, with its space, and with its author's account.
CREATE TABLE private_umbrae_grandfathered (
    uri         TEXT        PRIMARY KEY,
    cid         TEXT        NOT NULL,
    space_id    BIGINT      NOT NULL,
    repo        TEXT        NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX private_umbrae_grandfathered_repo ON private_umbrae_grandfathered (repo);
