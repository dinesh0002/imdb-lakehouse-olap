CREATE TABLE IF NOT EXISTS stg_name_basics (
    nconst VARCHAR PRIMARY KEY,
    primaryName VARCHAR,
    birthYear INTEGER,
    deathYear INTEGER,
    primaryProfession VARCHAR,
    knownForTitles VARCHAR
);

CREATE INDEX IF NOT EXISTS idx_name_basics_primary_name ON stg_name_basics (primaryName);
