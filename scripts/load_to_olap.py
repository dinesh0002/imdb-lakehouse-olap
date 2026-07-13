import os
import glob
import time
import logging as logger

import duckdb
from pyspark.sql import SparkSession

from load_yaml import load_yaml

logger.basicConfig(level=logger.INFO, format="%(asctime)s %(levelname)s %(message)s")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.environ.get("PROJECT_ROOT", os.path.dirname(SCRIPT_DIR))
SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

# Shared queries to run with spark and DuckDB
QUERIES = {
    "avg_rating_trend_by_year": """
        SELECT b.startYear, ROUND(AVG(r.averageRating), 2) AS avg_rating, COUNT(*) AS title_count
        FROM stg_title_basics b
        JOIN stg_title_ratings r ON b.tconst = r.tconst
        WHERE b.startYear IS NOT NULL
        GROUP BY b.startYear
        ORDER BY b.startYear
    """,
    "top_genres_by_avg_rating": """
        SELECT b.genres, ROUND(AVG(r.averageRating), 2) AS avg_rating, COUNT(*) AS title_count
        FROM stg_title_basics b
        JOIN stg_title_ratings r ON b.tconst = r.tconst
        WHERE b.genres IS NOT NULL AND r.numVotes >= 1000
        GROUP BY b.genres
        ORDER BY avg_rating DESC
        LIMIT 20
    """,
    "top_actors_by_title_count": """
        SELECT n.primaryName, COUNT(DISTINCT p.tconst) AS title_count
        FROM stg_title_principals p
        JOIN stg_name_basics n ON p.nconst = n.nconst
        WHERE p.category IN ('actor', 'actress')
        GROUP BY n.primaryName
        ORDER BY title_count DESC
        LIMIT 20
    """,
    "titles_per_region_since_2010": """
        SELECT a.region, COUNT(*) AS title_count
        FROM stg_title_akas a
        JOIN stg_title_basics b ON a.titleId = b.tconst
        WHERE a.region IS NOT NULL AND b.startYear >= 2010
        GROUP BY a.region
        ORDER BY title_count DESC
        LIMIT 20
    """,
    "rating_and_votes_by_type_and_decade": """
        SELECT b.titleType, (b.startYear / 10) * 10 AS decade,
               ROUND(AVG(r.averageRating), 2) AS avg_rating, SUM(r.numVotes) AS total_votes
        FROM stg_title_basics b
        JOIN stg_title_ratings r ON b.tconst = r.tconst
        WHERE b.startYear IS NOT NULL
        GROUP BY b.titleType, decade
        ORDER BY decade, b.titleType
    """,
}


class OlapLoader:

    # Loads config and sets up staging load path and table metadata
    def __init__(self):
        logger.info("Initilizing required vars")
        self.load_yaml = load_yaml()
        self.staging_load_path = os.path.join(PROJECT_ROOT, self.load_yaml['staging_load_path'])
        self.stg_tables = self.load_yaml['stg_tables']
        self.spark = None
        self.duckdb_conn = None
        logger.info("Initilization Completed")

    # Creates and returns the Spark session
    def get_spark_session(self):
        logger.info(f"Initializing Spark session with master {SPARK_MASTER}")
        self.spark = (
            SparkSession.builder
            .appName("imdb-olap-loader")
            .master(SPARK_MASTER)
            .getOrCreate()
        )
        return self.spark

    # Opens an in-memory DuckDB connection
    def get_duckdb_connection(self):
        logger.info("Connecting to in-memory DuckDB database")
        self.duckdb_conn = duckdb.connect(":memory:")
        return self.duckdb_conn

    # Registers a DuckDB view over each staging table's Parquet files
    def register_duckdb_views(self):
        total_tables = len(self.stg_tables)
        for idx, (table_name, meta) in enumerate(self.stg_tables.items(), start=1):
            parquet_glob = os.path.join(self.staging_load_path, table_name, "**", "*.parquet")
            matched_files = glob.glob(parquet_glob, recursive=True)
            if not matched_files:
                raise FileNotFoundError(f"No parquet files found under {parquet_glob}")

            columns = ", ".join(field["name"] for field in meta["schema"])
            logger.info(
                f"[{idx}/{total_tables}] Registering DuckDB view {table_name} "
                f"over {len(matched_files)} parquet file(s) at {parquet_glob}"
            )

            try:
                self.duckdb_conn.execute(
                    f"""
                    CREATE OR REPLACE VIEW {table_name} AS
                    SELECT {columns} FROM read_parquet('{parquet_glob}', hive_partitioning=true)
                    """
                )
            except Exception:
                logger.error(f"[{idx}/{total_tables}] Failed registering DuckDB view {table_name}")
                raise
            logger.info(f"[{idx}/{total_tables}] Registered view {table_name}")

    # Registers a Spark temp view over each staging table's Parquet files
    def register_spark_views(self):
        for table_name in self.stg_tables:
            path = os.path.join(self.staging_load_path, table_name)
            logger.info(f"Registering Spark temp view {table_name} from {path}")
            self.spark.read.parquet(path).createOrReplaceTempView(table_name)

    # Runs each analytics query against Spark and times it
    def run_spark_queries(self):
        timings = {}
        for name, query in QUERIES.items():
            logger.info(f"[Spark] Running query: {name}")
            start = time.perf_counter()
            self.spark.sql(query).collect()
            elapsed = time.perf_counter() - start
            timings[name] = elapsed
            logger.info(f"[Spark] '{name}' took {elapsed:.3f}s")
        return timings

    # Runs each analytics query against DuckDB and times it
    def run_duckdb_queries(self):
        timings = {}
        for name, query in QUERIES.items():
            logger.info(f"[DuckDB] Running query: {name}")
            start = time.perf_counter()
            self.duckdb_conn.execute(query).fetchall()
            elapsed = time.perf_counter() - start
            timings[name] = elapsed
            logger.info(f"[DuckDB] '{name}' took {elapsed:.3f}s")
        return timings

    # Builds and logs a markdown table comparing Spark vs DuckDB query timings
    def write_benchmark_report(self, spark_timings, duckdb_timings):
        lines = [
            "| Query | Spark (s) | DuckDB (s) | Speedup (Spark / DuckDB) |",
            "|---|---:|---:|---:|",
        ]

        for name in QUERIES:
            spark_t = spark_timings[name]
            duckdb_t = duckdb_timings[name]
            speedup = spark_t / duckdb_t if duckdb_t > 0 else float("inf")
            lines.append(f"| {name} | {spark_t:.3f} | {duckdb_t:.3f} | {speedup:.1f}x |")

        logger.info(lines)

    # Runs the full benchmark: DuckDB views + queries, then Spark views + queries
    def run(self):
        try:
            self.get_duckdb_connection()
            self.register_duckdb_views()
            duckdb_timings = self.run_duckdb_queries()

            self.get_spark_session()
            self.register_spark_views()
            spark_timings = self.run_spark_queries()

            self.write_benchmark_report(spark_timings, duckdb_timings)

        except Exception:
            logger.error("Failed to run OLAP load and benchmark")
            raise
        finally:
            if self.spark:
                self.spark.stop()
            if self.duckdb_conn:
                self.duckdb_conn.close()


if __name__ == "__main__":
    OlapLoader().run()
