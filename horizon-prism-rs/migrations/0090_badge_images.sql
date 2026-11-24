-- Badge images (badge design v1 §3): each uploaded or imported image as
-- the PNG Prism made of it, named by that PNG's SHA-256 and served at
-- /badges/<hash>.png.
CREATE TABLE badge_images (
    hash       TEXT PRIMARY KEY,
    png        BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A one-line badge's icon URL, fetched once: the image it became, or why
-- it could not be stored (the badge then shows as a check).
CREATE TABLE badge_icon_imports (
    icon_url TEXT PRIMARY KEY,
    hash     TEXT,
    error    TEXT,
    tried_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
