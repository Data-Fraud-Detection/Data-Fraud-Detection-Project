"""Silver layer: typed, validated, unit-normalised and aggregated usage.

Tables produced
  ocs_usage_clean        row-level, valid rows only
  ocs_usage_quarantine   row-level, invalid rows with the reason they failed
  daily_usage            customer x date x segment x primary offer x category
                         (ADDON supplementary offers are deliberately summed together)
  daily_supp_usage       customer x date x segment x primary x supplementary offer
  daily_free_units       customer x date x category x free-unit key
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import MIB, Config

CANONICAL = [
    "subscriber", "usage_date", "customer_segment", "primary_offer", "supp_offer",
    "offer_category", "upload_bytes", "download_bytes", "free_unit_type", "free_unit_bytes",
]
VALID_CATEGORIES = ("BASE", "ADDON")
ADDON_FREE_KEY = "ADDON_ALL"
DAILY_KEYS = ["subscriber", "usage_date", "customer_segment", "primary_offer", "offer_category"]


def standardise(bronze: DataFrame, cfg: Config) -> DataFrame:
    """Rename to canonical names, cast types, normalise text. No rows are dropped here."""
    mapping = cfg["columns"]
    cols = []
    for canon in CANONICAL:
        raw_name = mapping[canon]
        c = F.col(raw_name) if raw_name in bronze.columns else F.lit(None)
        if canon in ("upload_bytes", "download_bytes", "free_unit_bytes"):
            c = c.cast("double")
        elif canon == "usage_date":
            c = F.to_date(c.cast("string"), cfg["usage_date_format"])
        elif canon == "offer_category":
            c = F.upper(F.trim(c.cast("string")))
        else:
            c = F.trim(c.cast("string"))
        cols.append(c.alias(canon))
    # Keep every other raw column except the ones configured as null-heavy.
    mapped = set(mapping.values())
    dropped = set(cfg["silver"]["drop_columns"])
    carried = [
        F.col(c) for c in bronze.columns
        if c not in mapped and c not in dropped and c not in CANONICAL
    ]
    df = bronze.select(*cols, *carried)
    # free-unit type = regex group of the unit name; volume only counts on rows with a unit
    unit = F.nullif(F.regexp_extract("free_unit_type", cfg["free_unit_type_regex"], 1), F.lit(""))
    return df.withColumn("free_unit_type", unit).withColumn(
        "free_unit_bytes",
        F.when(F.col("free_unit_type").isNotNull(), F.col("free_unit_bytes")),
    )


def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split into (valid, quarantine). Quarantine keeps the first failed check."""
    reason = (
        F.when(F.col("subscriber").isNull() | (F.col("subscriber") == ""), "missing_subscriber")
        .when(F.col("usage_date").isNull(), "invalid_usage_date")
        .when(~F.col("offer_category").isin(*VALID_CATEGORIES), "invalid_offer_category")
        .when(F.col("primary_offer").isNull(), "missing_primary_offer")
        .when(
            F.col("upload_bytes").isNull() & F.col("download_bytes").isNull()
            & F.col("free_unit_bytes").isNull(),
            "no_volume_columns",
        )
        .when(
            (F.col("upload_bytes") < 0) | (F.col("download_bytes") < 0)
            | (F.col("free_unit_bytes") < 0),
            "negative_volume",
        )
    )
    flagged = df.withColumn("_dq_reason", reason)
    valid = flagged.filter(F.col("_dq_reason").isNull()).drop("_dq_reason")
    bad = flagged.filter(F.col("_dq_reason").isNotNull())
    return valid, bad


def clean(bronze: DataFrame, cfg: Config) -> tuple[DataFrame, DataFrame]:
    valid, bad = validate(standardise(bronze, cfg))
    if cfg["silver"]["dedupe_exact_rows"]:
        valid = valid.dropDuplicates(CANONICAL)
    valid = valid.fillna(0.0, subset=["upload_bytes", "download_bytes"])
    return valid, bad


def null_report(df: DataFrame, cfg: Config) -> DataFrame:
    """Null fraction per column of the clean table, flagged when above null_warn_fraction."""
    exprs = [F.count("*").alias("__rows")] + [
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]
    counts = df.agg(*exprs).collect()[0].asDict()  # one pass over the data
    total = counts.pop("__rows")
    rows = [(c, int(n or 0), (n or 0) / total if total else 0.0, int(total)) for c, n in counts.items()]
    out = df.sparkSession.createDataFrame(
        rows, "column_name string, null_count long, null_fraction double, rows_profiled long"
    )
    return (
        out.withColumn("warn", F.col("null_fraction") >= cfg["silver"]["null_warn_fraction"])
        .withColumn("run_ts", F.current_timestamp())
    )


def daily_usage(clean_df: DataFrame, cfg: Config) -> DataFrame:
    """One row per customer/date/segment/primary offer/category with volumes in the
    configured unit. Ratio is computed on aggregated volumes (never averaged per row) and is
    NULL below the download guardrail; zero-download/positive-upload goes to its own flag."""
    div = float(cfg.unit_divisor)
    min_dl_bytes = float(cfg.thr["ratio_min_download_mib"] * MIB)

    agg = clean_df.groupBy(*DAILY_KEYS).agg(
        F.sum("upload_bytes").alias("upload_bytes"),
        F.sum("download_bytes").alias("download_bytes"),
        F.countDistinct("supp_offer").alias("supp_offer_count"),
    )
    return (
        agg.withColumn("upload_gb", F.col("upload_bytes") / div)
        .withColumn("download_gb", F.col("download_bytes") / div)
        .withColumn("total_gb", (F.col("upload_bytes") + F.col("download_bytes")) / div)
        .withColumn(
            "ul_dl_ratio",
            F.when(F.col("download_bytes") >= min_dl_bytes,
                   F.col("upload_bytes") / F.col("download_bytes")),
        )
        .withColumn(
            "zero_dl_pos_ul",
            (F.col("download_bytes") == 0) & (F.col("upload_bytes") > 0),
        )
        .drop("upload_bytes", "download_bytes")
    )


def daily_supp_usage(clean_df: DataFrame, cfg: Config) -> DataFrame:
    div = float(cfg.unit_divisor)
    return (
        clean_df.filter(F.col("supp_offer").isNotNull() & (F.col("supp_offer") != ""))
        .groupBy(*DAILY_KEYS, "supp_offer")
        .agg(((F.sum("upload_bytes") + F.sum("download_bytes")) / div).alias("total_gb"))
    )


def daily_free_units(clean_df: DataFrame, cfg: Config) -> DataFrame:
    """Free-unit consumption per customer/day. BASE keeps the unit type; all ADDON free units
    are summed per customer (this is the build that reproduces the documented thresholds)."""
    div = float(cfg.unit_divisor)
    key = F.when(F.col("offer_category") == "ADDON", F.lit(ADDON_FREE_KEY)).otherwise(
        F.col("free_unit_type")
    )
    return (
        clean_df.filter(F.col("free_unit_bytes").isNotNull() & (F.col("free_unit_bytes") > 0))
        .withColumn("free_unit_key", key)
        .filter(F.col("free_unit_key").isNotNull())
        .groupBy("subscriber", "usage_date", "offer_category", "free_unit_key")
        .agg((F.sum("free_unit_bytes") / div).alias("free_gb"))
    )
