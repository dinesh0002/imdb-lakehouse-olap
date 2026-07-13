# IMDb Lakehouse OLAP Benchmark

## Data folder

`data/` (raw IMDb TSVs, staging Parquet, and any DuckDB files) is **gitignored** — it holds the full IMDb dataset plus derived Parquet output, which is large and fully reproducible by running `scripts/etl_job.py`, so there's no reason to commit it. A screenshot of a run is attached below instead, for reference:

![Data Folderscreenshot](docs/screenshot.png)

## Why DuckDB as the OLAP engine

DuckDB was chosen as the OLAP engine to benchmark against Spark for a few reasons:

- **Zero infrastructure** — it runs in-process with no cluster or master to stand up, unlike Spark which needs a running `SPARK_MASTER_URL` cluster.
- **Vectorized single-node execution** — purpose-built for scan/join/aggregate workloads over local Parquet.
- **Native Parquet support** — `read_parquet(..., hive_partitioning=true)` reads the existing partitioned staging layer directly, with no conversion or load step required.
- **SQL-compatible with Spark SQL** — the same `QUERIES` can be run unmodified against both engines, keeping the comparison apples-to-apples.

The intended OLAP schema — tables with `PRIMARY KEY` and supporting indexes on the columns used for joins/filters/group-bys in the analytics queries (e.g. `stg_title_ratings.tconst`, `stg_title_principals.nconst`, `stg_title_basics.startYear`) — is documented as DDL in `scripts/duckdb_schema/*.sql`, one file per staging table. The benchmark script itself does not run this DDL: instead, it creates a DuckDB **view** per staging table directly over `read_parquet(..., hive_partitioning=true)`, so queries execute straight against the Parquet files with no separate load step, no persisted table copy, and no risk of the load-time OOM/locking issues a full table load can hit on a small machine.

## Architecture

- **Extract**: `scripts/etl_job.py` downloads the IMDb dataset from Kaggle into `data/raw_layer`.
- **Transform (Spark)**: `scripts/etl_job.py` reads the raw TSVs with an explicit schema, cleans them, and writes Snappy-compressed, partitioned Parquet to `data/staging_layer`.
- **Load (DuckDB)**: `scripts/load_to_olap.py` registers a DuckDB view per staging table directly over the staging Parquet files via `read_parquet(..., hive_partitioning=true)` — no separate load step or persisted table copy. The equivalent indexed-table DDL is kept in `scripts/duckdb_schema/*.sql` as the reference OLAP schema.
- **Analytics**: the same 5 SQL queries are run against Spark (reading Parquet directly) and against DuckDB (also reading the same Parquet directly via views), timing each.

## Benchmark methodology

- Both engines run the *identical* SQL text against tables/views with identical schemas, so the comparison isolates the effect of engine, not query differences.
- Spark queries read Parquet directly from `data/staging_layer` (no caching), representing ad-hoc analytics directly on the data lake.
- DuckDB queries also read the same Parquet files directly, via views created with `CREATE OR REPLACE VIEW ... AS SELECT ... FROM read_parquet(...)`, with no prior load or indexing step.
- Each query is timed once, wall-clock, wrapping the full execution + result fetch (`.collect()` for Spark, `.fetchall()` for DuckDB).

## Results

# Attempt 1

| Query | Spark (s) | DuckDB (s) | Speedup (Spark / DuckDB) |
|---|---:|---:|---:|
| avg_rating_trend_by_year | 15.206 | 3.061 | 5.0x |
| top_genres_by_avg_rating | 11.586 | 1.175 | 9.9x |
| top_actors_by_title_count | 113.886 | 57.722 | 2.0x |
| titles_per_region_since_2010 | 42.702 | 7.293 | 5.9x |
| rating_and_votes_by_type_and_decade | 12.686 | 1.890 | 6.7x |

# Attempt 2

| Query | Spark (s) | DuckDB (s) | Speedup (Spark / DuckDB) |
|---|---:|---:|---:|
| avg_rating_trend_by_year | 19.330 | 1.852 | 10.4x |
| top_genres_by_avg_rating | 12.799 | 0.833 | 15.4x |
| top_actors_by_title_count | 167.842 | 67.417 | 2.5x |
| titles_per_region_since_2010 | 47.071 | 8.549 | 5.5x |
| rating_and_votes_by_type_and_decade | 14.615 | 2.204 | 6.6x |

# Attempt 3

| Query | Spark (s) | DuckDB (s) | Speedup (Spark / DuckDB) |
|---|---:|---:|---:|
| avg_rating_trend_by_year | 27.473 | 1.817 | 15.1x |
| top_genres_by_avg_rating | 21.985 | 1.027 | 21.4x |
| top_actors_by_title_count | 282.064 | 48.097 | 5.9x |
| titles_per_region_since_2010 | 87.049 | 6.854 | 12.7x |
| rating_and_votes_by_type_and_decade | 27.892 | 1.838 | 15.2x |

## Conclusion

DuckDB, querying the same Parquet files directly via views with no prior load step, consistently outperforms Spark querying the same data, since Spark pays the cost of distributed job scheduling and shuffles for the joins/aggregations, while DuckDB executes single-process vectorized joins directly over the local Parquet files.

## Setup & Running

### Prerequisites

- **Docker** and **Docker Compose** — runs the Spark master/worker cluster used by `etl_job.py` and the Spark side of the benchmark.
- **Kaggle account + API token** — needed to download the IMDb dataset. Generate one at `kaggle.com` → Account → **Create New API Token**, which gives you a username and key.
- **Python 3.11+** (optional, only needed if you want to run scripts directly on the host instead of inside the Spark container).

### Steps

1. **Clone the repo and move into it**
   ```bash
   git clone <repo-url>
   cd imdb-lakehouse-olap
   ```

2. **Add Kaggle credentials**
   Create a `.env` file in the project root:
   ```bash
   KAGGLE_USERNAME=<your-kaggle-username>
   KAGGLE_KEY=<your-kaggle-api-key>
   ```

3. **Build and start the Spark cluster**
   ```bash
   docker compose up -d --build
   ```
   Confirm the master is up and the worker registered at `http://localhost:8080`.

4. **Run the ETL job** (downloads the IMDb dataset from Kaggle, cleans it, writes partitioned Parquet to `data/staging_layer`)
   ```bash
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/etl_job.py
   ```

5. **Run the OLAP benchmark** (creates DuckDB views over the staging Parquet, runs the 5 analytics queries against both Spark and DuckDB, and logs the timing comparison)
   ```bash
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/load_to_olap.py
   ```

6. **Tear down the cluster when done**
   ```bash
   docker compose down
   ```

Both scripts read shared settings (dataset name, load paths, staging table schemas) from `scripts/config.yaml` — edit that file if you need to point at different paths or add/remove staging tables.

#### Running on the host instead of in Docker

If you'd rather iterate locally without the Spark cluster:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 scripts/etl_job.py
python3 scripts/load_to_olap.py
```
Note that `get_spark_session()` still needs a reachable Spark master — either point `SPARK_MASTER_URL` at a running cluster (e.g. `spark://localhost:7077` if the Docker cluster is up and its port is published to the host) or comment out the Spark portions of `run()` to exercise the DuckDB-only path.
