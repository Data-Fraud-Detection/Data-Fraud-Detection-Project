"""Rule engine. Every rule emits rows in one long schema so scoring and investigation
tooling stay rule-agnostic and new rules can be added without schema changes.

HIT_SCHEMA: subscriber, usage_date, offer_category, rule_id, level, value, threshold
  multiple (= value / threshold) is added at the end for ranking.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import Config
from .thresholds import cohort_keys

HIT_COLS = ["subscriber", "usage_date", "offer_category", "rule_id", "level", "value", "threshold"]


def _hits(df: DataFrame, rule_id: str, value: str, threshold: str, level=None) -> DataFrame:
    return df.select(
        "subscriber", "usage_date", "offer_category",
        F.lit(rule_id).alias("rule_id"),
        (level if level is not None else F.lit(None).cast("string")).alias("level"),
        F.col(value).cast("double").alias("value"),
        F.col(threshold).cast("double").alias("threshold"),
    )


def volume_rules(daily: DataFrame, cohort_thr: DataFrame, cfg: Config) -> DataFrame:
    """Rules 01-04 against cohort thresholds (strict >, as specified)."""
    t = cfg.thr
    j = daily.join(F.broadcast(cohort_thr), on=cohort_keys(cfg), how="left")

    r01 = j.filter(F.col("thr_total").isNotNull() & (F.col("total_gb") > F.col("thr_total"))
                   & (F.col("total_gb") >= t["min_total_gb"]))
    r02 = j.filter(F.col("thr_download").isNotNull() & (F.col("download_gb") > F.col("thr_download"))
                   & (F.col("download_gb") >= t["min_download_gb"]))
    r03 = j.filter(F.col("thr_upload").isNotNull() & (F.col("upload_gb") > F.col("thr_upload"))
                   & (F.col("upload_gb") >= t["min_upload_gb"]))
    r04 = j.filter(F.col("thr_ratio").isNotNull() & (F.col("ul_dl_ratio") > F.col("thr_ratio"))
                   & (F.col("upload_gb") >= t["ratio_min_upload_gb"]))

    return (
        _hits(r01, "r01", "total_gb", "thr_total")
        .unionByName(_hits(r02, "r02", "download_gb", "thr_download"))
        .unionByName(_hits(r03, "r03", "upload_gb", "thr_upload"))
        .unionByName(_hits(r04, "r04", "ul_dl_ratio", "thr_ratio"))
    )


def free_unit_rule(free: DataFrame, free_thr: DataFrame, cfg: Config) -> DataFrame:
    """Rule 05: highest applicable level of spike (daily) / high / medium (rolling weekly)."""
    window = cfg.thr["free_unit"]["weekly_window_days"]
    day = F.datediff(F.col("usage_date"), F.lit("1970-01-01").cast("date"))
    w = (
        Window.partitionBy("subscriber", "offer_category", "free_unit_key")
        .orderBy(day)
        .rangeBetween(-(window - 1), 0)
    )
    j = free.join(F.broadcast(free_thr), on=["offer_category", "free_unit_key"], how="inner")
    j = j.withColumn("weekly_gb", F.sum("free_gb").over(w))

    level = (
        F.when(F.col("free_gb") >= F.col("thr_spike"), "spike")
        .when(F.col("weekly_gb") >= F.col("thr_high"), "high")
        .when(F.col("weekly_gb") >= F.col("thr_medium"), "medium")
    )
    j = j.withColumn("level", level).filter(F.col("level").isNotNull())
    value = F.when(F.col("level") == "spike", F.col("free_gb")).otherwise(F.col("weekly_gb"))
    thr = (
        F.when(F.col("level") == "spike", F.col("thr_spike"))
        .when(F.col("level") == "high", F.col("thr_high"))
        .otherwise(F.col("thr_medium"))
    )
    return _hits(j.withColumn("v", value).withColumn("t", thr), "r05", "v", "t", F.col("level"))


def peer_rule(supp: DataFrame, peer_thr: DataFrame, cfg: Config) -> DataFrame:
    """Rule 06: supplementary usage >= multiplier x peer P99 and >= minimum usage."""
    p = cfg.thr["peer"]
    j = supp.join(
        F.broadcast(peer_thr),
        on=[k for k in peer_thr.columns if k in supp.columns],
        how="left",
    )
    mult = F.when(F.col("offer_category") == "ADDON", F.lit(p["addon_multiplier"])).otherwise(
        F.lit(p["base_multiplier"])
    )
    j = j.withColumn("limit", F.col("thr_peer") * mult).filter(
        F.col("thr_peer").isNotNull()
        & (F.col("total_gb") >= p["min_usage_gb"])
        & (F.col("total_gb") >= F.col("limit"))
    )
    return _hits(j, "r06", "total_gb", "limit")


def supp_count_rule(supp: DataFrame, cfg: Config) -> DataFrame:
    """Rule 07: distinct supplementary offers per customer, category and day. Every day is judged the same way."""
    s = cfg.thr["supp_count"]
    counts = supp.groupBy("subscriber", "offer_category", "usage_date").agg(
        F.countDistinct("supp_offer").alias("n_supp"),
    )
    minimum = F.when(F.col("offer_category") == "ADDON", F.lit(s["addon_min"])).otherwise(
        F.lit(s["base_min"])
    )
    hits = counts.withColumn("min_n", minimum).filter(F.col("n_supp") >= F.col("min_n"))
    return _hits(hits, "r07", "n_supp", "min_n")


def with_multiple(hits: DataFrame) -> DataFrame:
    return hits.withColumn(
        "multiple", F.when(F.col("threshold") > 0, F.col("value") / F.col("threshold"))
    )
