# PROMPTS.md

This file records the prompts used with an LLM assistant to develop and document this project.

**LLM used:** Claude Sonnet 5 (Anthropic).

## Logging & error handling in the DuckDB load step

> load_duckdb_tables is quite slow, can we add some loggers or some progress bar in the log or catch exceptions as loading is taking lot of time

> self.duckdb_conn.execute(f"DELETE FROM {table_name}") is not coming in the logs, is there some problem with deleting the table in duckdb and the log is not coming up

## Switching DuckDB from loaded tables to Parquet views

> instead of creating the table, can we read the direct file in duckdb from parquet path and run the similar queries ?

> provide me a reason, why duckdb is choosen and why tables not created in duckdb and ran from created the views.

## Fixing runtime errors

> \[traceback\] `_duckdb.IOException: IO Error: Could not set lock on file ...` resolve the error

## Code documentation

> add single line comments for each method before it for all the .py files

## README rewrites

> add in the readme.md that gitignoring the data folder as it contains lot of parquet files and raw data but attaching screenshort.
> in readme.md also provide what all are required to setup and run the etl_job.py and load_to_olap.py with commands steps by step in the end

## This file

> Please include a PROMPTS.md file (markdown formatted) containing all the prompts.