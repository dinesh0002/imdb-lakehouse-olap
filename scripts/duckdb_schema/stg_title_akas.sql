CREATE TABLE IF NOT EXISTS stg_title_akas (
    titleId VARCHAR,
    ordering INTEGER,
    title VARCHAR,
    region VARCHAR,
    language VARCHAR,
    types VARCHAR,
    attributes VARCHAR,
    isOriginalTitle INTEGER,
    PRIMARY KEY (titleId, ordering)
);

CREATE INDEX IF NOT EXISTS idx_title_akas_title_id ON stg_title_akas (titleId);
CREATE INDEX IF NOT EXISTS idx_title_akas_region ON stg_title_akas (region);
