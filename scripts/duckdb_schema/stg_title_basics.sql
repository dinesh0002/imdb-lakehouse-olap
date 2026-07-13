CREATE TABLE IF NOT EXISTS stg_title_basics (
    tconst VARCHAR PRIMARY KEY,
    titleType VARCHAR,
    primaryTitle VARCHAR,
    originalTitle VARCHAR,
    isAdult INTEGER,
    startYear INTEGER,
    endYear INTEGER,
    runtimeMinutes INTEGER,
    genres VARCHAR
);

CREATE INDEX IF NOT EXISTS idx_title_basics_start_year ON stg_title_basics (startYear);
CREATE INDEX IF NOT EXISTS idx_title_basics_title_type ON stg_title_basics (titleType);
