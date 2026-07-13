CREATE TABLE IF NOT EXISTS stg_title_principals (
    tconst VARCHAR,
    ordering INTEGER,
    nconst VARCHAR,
    category VARCHAR,
    job VARCHAR,
    characters VARCHAR,
    PRIMARY KEY (tconst, ordering)
);

CREATE INDEX IF NOT EXISTS idx_title_principals_tconst ON stg_title_principals (tconst);
CREATE INDEX IF NOT EXISTS idx_title_principals_nconst ON stg_title_principals (nconst);
CREATE INDEX IF NOT EXISTS idx_title_principals_category ON stg_title_principals (category);
