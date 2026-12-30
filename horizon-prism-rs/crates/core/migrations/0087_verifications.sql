-- Verification records (app.bsky.graph.verification) issued by the
-- verifiers this Prism trusts: from cairn's trusted verifier, the
-- operator's `verification.trusted_verifiers` and each badge's verifiers.
-- Kept in every indexing mode; a verifier that leaves the trusted set has
-- its rows deleted.
CREATE TABLE verifications (
    uri          TEXT        PRIMARY KEY,
    issuer       TEXT        NOT NULL,
    subject      TEXT        NOT NULL,
    handle       TEXT        NOT NULL,
    display_name TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL,
    indexed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX verifications_subject ON verifications (subject);
CREATE INDEX verifications_issuer ON verifications (issuer);
