CREATE TABLE IF NOT EXISTS stg_title_ratings (
    tconst VARCHAR PRIMARY KEY,
    averageRating DOUBLE,
    numVotes INTEGER
);

CREATE INDEX IF NOT EXISTS idx_title_ratings_num_votes ON stg_title_ratings (numVotes);
