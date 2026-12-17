"""Delta read/write helpers."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

# Cheap file-size management: small files are compacted as part of normal writes, so the
# (more expensive) OPTIMIZE command is not needed on every run.
TABLE_PROPERTIES = (
    "delta.autoOptimize.optimizeWrite = true",
    "delta.autoOptimize.autoCompact = true",
)


def ensure_schemas(spark: SparkSession, catalog: str, schemas: dict[str, str]) -> None:
    for schema in schemas.values():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")


def table_exists(spark: SparkSession, table: str) -> bool:
    return spark.catalog.tableExists(table)


def _set_properties(spark: SparkSession, table: str) -> None:
    try:
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ({', '.join(TABLE_PROPERTIES)})")
    except Exception as exc:  # noqa: BLE001  (not supported everywhere; purely an optimisation)
        print(f"table properties skipped for {table}: {exc}")


def write_table(
    df: DataFrame,
    table: str,
    partition_by: str | None = None,
    mode: str = "overwrite",
) -> None:
    """Delta write. Partitioned overwrites are dynamic, so a run only replaces the date
    partitions present in df and never rewrites untouched history."""
    spark = df.sparkSession
    existed = table_exists(spark, table)
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(partition_by)
        if mode == "overwrite":
            writer = writer.option("partitionOverwriteMode", "dynamic")
    elif mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(table)
    if not existed:
        _set_properties(spark, table)


def append_table(df: DataFrame, table: str, partition_by: str | None = None) -> None:
    write_table(df, table, partition_by=partition_by, mode="append")


def optimize_table(spark: SparkSession, table: str, zorder_by: str | None = None) -> None:
    """Optional OPTIMIZE (costs compute); enabled with processing.optimize_after_write."""
    try:
        spark.sql(f"OPTIMIZE {table}" + (f" ZORDER BY ({zorder_by})" if zorder_by else ""))
    except Exception as exc:  # noqa: BLE001
        print(f"OPTIMIZE skipped for {table}: {exc}")
