# Import python lib
import os
import logging as logger
from kaggle.api.kaggle_api_extended import KaggleApi

# Import Helper lib
from load_yaml import load_yaml

# Load pyspark lib
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)
import pyspark.sql.functions as F

logger.basicConfig(level=logger.INFO, format="%(asctime)s %(levelname)s %(message)s")

PROJECT_ROOT = os.environ.get("PROJECT_ROOT")
SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

SCHEMA_TYPE_MAP = {
    "string": StringType(),
    "int": IntegerType(),
    "double": DoubleType(),
}

class ETLJob:

    # Loads config and sets up load paths, CSV options, and staging table metadata
    def __init__(self):
        logger.info("Initilizing required vars")
        self.load_yaml = load_yaml()
        self.dataset = self.load_yaml['dataset']
        self.raw_load_path = os.path.join(PROJECT_ROOT, self.load_yaml['raw_load_path'])
        self.staging_load_path = os.path.join(PROJECT_ROOT, self.load_yaml['staging_load_path'])
        self.marts_load_path = os.path.join(PROJECT_ROOT, self.load_yaml['marts_load_path'])
        self.tsv_sep = self.load_yaml['csv_config']['sep']['tsv']
        self.treat_nulls = self.load_yaml['csv_config']['treat_null']
        self.stg_tables = self.load_yaml['stg_tables']
        self.spark = None
        logger.info("Initilization Completed")

    # Downloads and unzips the Kaggle dataset into the raw layer
    def extract_kaggle_dataset_unzip(self):
        logger.info("Initilizing extracting kaggle dataset")
        os.makedirs(self.raw_load_path, exist_ok=True)
        try:
            api = KaggleApi()
            api.authenticate()
            logger.info(f"Downloading dataset {self.dataset} to {self.raw_load_path}")
            api.dataset_download_files(self.dataset, path=self.raw_load_path, unzip=True, quiet=False)
        except Exception:
            logger.error(f"Failed to download dataset {self.dataset}")
            raise

    # Creates and returns the Spark session
    def get_spark_session(self):
        logger.info(f"Initializing Spark session with master {SPARK_MASTER}")
        self.spark = (
            SparkSession.builder
            .appName("imdb-etl-job")
            .master(SPARK_MASTER)
            .getOrCreate()
        )
        return self.spark

    # Builds a Spark StructType schema from the table's config schema fields
    def build_schema(self, table_meta):
        return StructType([
            StructField(field["name"], SCHEMA_TYPE_MAP[field["type"]], True)
            for field in table_meta["schema"]
        ])

    # Reads a raw TSV file into a DataFrame using the table's schema
    def read_raw_table(self, table_meta):
        path = os.path.join(self.raw_load_path, table_meta["raw_file_name"])
        schema = self.build_schema(table_meta)
        logger.info(f"Reading raw table {path}")
        return (
            self.spark.read
            .option("header", True)
            .option("sep", self.tsv_sep)
            .option("nullValue", self.treat_nulls)
            .option("quote", "")
            .schema(schema)
            .csv(path)
        )

    # Trims whitespace from all string columns in the DataFrame
    def clean(self, df):
        string_cols = [f.name for f in df.schema.fields if f.dataType == StringType()]
        for column in string_cols:
            df = df.withColumn(column, F.trim(F.col(column)))
        return df

    # Reads, cleans, and writes each staging table as partitioned Parquet
    def build_stage_tables(self):

        for table_name, meta in self.stg_tables.items():
            logger.info(f"Staging stage {table_name} table")
            df = self.clean(self.read_raw_table(meta))

            output_path = os.path.join(self.staging_load_path, table_name)
            writer = df.write.mode("overwrite").option("compression", "snappy")

            if meta["partition_by"]:
                writer = writer.partitionBy(meta["partition_by"])

            logger.info(f"Writing staging table {table_name} to {output_path}")
            writer.parquet(output_path)
                       
    # Runs the full ETL job: extract, start Spark, and build staging tables
    def run(self):
        try:
            self.extract_kaggle_dataset_unzip()
            self.get_spark_session()
            os.makedirs(self.staging_load_path, exist_ok=True)
            self.build_stage_tables()
        except Exception:
            logger.error("Failed to run ETL job")
            raise
        finally:
            if self.spark:
                self.spark.stop()

if __name__ == "__main__":
    ETLJob().run()
