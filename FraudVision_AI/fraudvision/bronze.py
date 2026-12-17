"""Bronze layer: raw, append-only ingest. No business transformation."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import Config

BRONZE_TABLE = "ocs_usage"


def ingest(spark: SparkSession, cfg: Config) -> None:
    """Incrementally load new landing files with Auto Loader.

    All source columns stay strings (inferColumnTypes=false) so a bad value can never
    fail ingestion; typing and validation happen in silver. Lineage columns are added.
    """
    src = cfg["source"]
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", src["format"])
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation", f"{src['checkpoint_path']}/schema")
    )
    for key, value in src.get("options", {}).items():
        reader = reader.option(key, value)

    df = (
        reader.load(src["path"])
        .drop(*cfg["bronze"]["exclude_columns"])
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

    (
        df.writeStream.format("delta")
        .option("checkpointLocation", f"{src['checkpoint_path']}/bronze")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(cfg.table("bronze", BRONZE_TABLE))
        .awaitTermination()
    )
