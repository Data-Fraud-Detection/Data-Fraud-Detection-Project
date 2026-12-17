# ======================================================================
# OLD CODE (scoring.py) - FULLY COMMENTED OUT. NEW CODE STARTS BELOW.
# ======================================================================
# """Subscriber risk scoring and the model-ready feature table."""
#
# from __future__ import annotations
#
# from pyspark.sql import DataFrame, SparkSession, Window
# from pyspark.sql import functions as F
#
# from .config import Config
#
# VOLUME_RULES = ("r01", "r02", "r03")
# ALL_RULES = ("r01", "r02", "r03", "r04", "r05", "r06", "r07")
#
#
# def _points_df(spark: SparkSession, cfg: Config) -> DataFrame:
#     rows = [
#         (rule, cat.upper(), float(pts))
#         for rule, by_cat in cfg["scoring"]["points"].items()
#         for cat, pts in by_cat.items()
#     ]
#     return spark.createDataFrame(rows, "rule_id string, offer_category string, points double")
#
#
# def band_expr(cfg: Config, score_col: str = "risk_score"):
#     b = cfg["scoring"]["bands"]
#     s = F.col(score_col)
#     return (
#         F.when(s >= b["critical"], "Critical")
#         .when(s >= b["high"], "High")
#         .when(s >= b["medium"], "Medium")
#         .when(s >= b["low"], "Low")
#         .otherwise("None")
#     )
#
#
# def score_subscribers(hits: DataFrame, cfg: Config) -> DataFrame:
#     """One row per subscriber over all hits supplied (i.e. the scoring window).
#
#     Each day is scored on its own (a rule counts once per day, on the highest-point category
#     it fired on) and the subscriber keeps the score of the worst day, so scores do not grow
#     with the length of the window. Rules 1-3 measure the same behaviour (88% overlap), so
#     their combined points are capped. max_days_hit is the number of days with any hit.
#     """
#     spark = hits.sparkSession
#     scored = hits.join(_points_df(spark, cfg), on=["rule_id", "offer_category"], how="left")
#     per_rule = scored.groupBy("subscriber", "usage_date", "rule_id").agg(
#         F.max("points").alias("points"),
#         F.max("multiple").alias("max_multiple"),
#     )
#     is_vol = F.col("rule_id").isin(*VOLUME_RULES)
#     cap = float(cfg["scoring"]["volume_rules_cap"])
#     per_day = (
#         per_rule.groupBy("subscriber", "usage_date").agg(
#             F.sum(F.when(is_vol, F.col("points"))).alias("volume_points_raw"),
#             F.sum(F.when(~is_vol, F.col("points"))).alias("other_points"),
#             F.sort_array(F.collect_list("rule_id")).alias("rules_hit"),
#             F.max("max_multiple").alias("max_multiple"),
#         )
#         .fillna(0.0, subset=["volume_points_raw", "other_points"])
#         .withColumn("volume_points", F.least(F.col("volume_points_raw"), F.lit(cap)))
#         .withColumn("risk_score", F.least(F.col("volume_points") + F.col("other_points"),
#                                          F.lit(float(cfg["scoring"]["max_score"]))))
#     )
#     by_sub = Window.partitionBy("subscriber")
#     worst_day = Window.partitionBy("subscriber").orderBy(F.desc("risk_score"), F.desc("usage_date"))
#     return (
#         per_day.withColumn("max_days_hit", F.count(F.lit(1)).over(by_sub))
#         .withColumn("max_multiple", F.max("max_multiple").over(by_sub))
#         .withColumn("rn", F.row_number().over(worst_day))
#         .filter("rn = 1")
#         .withColumn("n_rules_hit", F.size("rules_hit"))
#         .withColumn("risk_band", band_expr(cfg))
#         .drop("rn", "usage_date", "volume_points_raw")
#     )
#
#
# def build_features(scores: DataFrame, daily: DataFrame, hits: DataFrame, cfg: Config) -> DataFrame:
#     """Subscriber-level feature table, the input contract for phase-2 anomaly / supervised
#     models. Behavioural features come from silver, rule features from the scored hits."""
#     behaviour = daily.groupBy("subscriber").agg(
#         F.countDistinct("usage_date").alias("active_days"),
#         F.avg("total_gb").alias("avg_daily_total_gb"),
#         F.max("total_gb").alias("max_daily_total_gb"),
#         F.stddev("total_gb").alias("std_daily_total_gb"),
#         F.avg("upload_gb").alias("avg_daily_upload_gb"),
#         F.avg("ul_dl_ratio").alias("avg_ul_dl_ratio"),
#         F.max("ul_dl_ratio").alias("max_ul_dl_ratio"),
#         F.max(F.col("zero_dl_pos_ul").cast("int")).alias("has_zero_dl_pos_ul"),
#         F.countDistinct("primary_offer").alias("n_primary_offers"),
#         F.max("supp_offer_count").alias("max_supp_offer_count"),
#         F.max((F.col("offer_category") == "ADDON").cast("int")).alias("uses_addon"),
#     )
#     # dominant primary offer / segment = the pair carrying the most volume for the subscriber
#     w = Window.partitionBy("subscriber").orderBy(F.desc("vol"))
#     dominant = (
#         daily.groupBy("subscriber", "primary_offer", "customer_segment")
#         .agg(F.sum("total_gb").alias("vol"))
#         .withColumn("rn", F.row_number().over(w))
#         .filter("rn = 1")
#         .select("subscriber", "primary_offer", "customer_segment")
#     )
#     # one pass over the hits: flagged days plus a hit count per rule (conditional counts, not a
#     # pivot, because Spark Connect rejects count("*") inside pivot)
#     rule_cols = [f"{r}_hits" for r in ALL_RULES]
#     hit_counts = hits.groupBy("subscriber").agg(
#         F.countDistinct("usage_date").alias("flagged_days"),
#         *[F.sum(F.when(F.col("rule_id") == r, 1).otherwise(0)).alias(f"{r}_hits") for r in ALL_RULES],
#     )
#     out = (
#         behaviour.join(dominant, "subscriber", "left")
#         .join(scores, "subscriber", "left")
#         .join(hit_counts, "subscriber", "left")
#         .withColumn("flag_rate", F.coalesce(F.col("flagged_days"), F.lit(0)) / F.col("active_days"))
#         .fillna(0, subset=["risk_score", "n_rules_hit", "flagged_days", *rule_cols])
#         .fillna({"risk_band": "None"})
#     )
#     return add_relative_features(out, cfg)
#
#
# def add_relative_features(df: DataFrame, cfg: Config) -> DataFrame:
#     """Compare each subscriber with the median of the same primary offer. Offers with fewer
#     than model.cohort_min_size subscribers fall back to the global median."""
#     min_n = cfg["model"]["cohort_min_size"]
#     cols = {"total": "avg_daily_total_gb", "max_total": "max_daily_total_gb",
#             "upload": "avg_daily_upload_gb"}
#
#     def medians(group_cols):
#         return df.groupBy(*group_cols).agg(
#             F.count("*").alias("n"),
#             *[F.percentile_approx(c, 0.5, 10000).alias(f"med_{k}") for k, c in cols.items()],
#         )
#
#     glob = medians([]).collect()[0]
#     out = df.join(medians(["primary_offer"]), "primary_offer", "left")
#     for k, c in cols.items():
#         med = F.when(F.col("n") >= min_n, F.col(f"med_{k}")).otherwise(
#             F.lit(float(glob[f"med_{k}"] or 0.0))
#         )
#         out = out.withColumn(f"{k}_rel", F.col(c) / F.when(med > 0, med))
#     return out.drop("n", *[f"med_{k}" for k in cols])

# ======================================================================
# NEW CODE (scoring.py)  -- has_zero_dl_pos_ul removed from build_features
# ======================================================================
"""Subscriber risk scoring and the model-ready feature table."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Config

VOLUME_RULES = ("r01", "r02", "r03")
ALL_RULES = ("r01", "r02", "r03", "r04", "r05", "r06", "r07")


def _points_df(spark: SparkSession, cfg: Config) -> DataFrame:
    rows = [
        (rule, cat.upper(), float(pts))
        for rule, by_cat in cfg["scoring"]["points"].items()
        for cat, pts in by_cat.items()
    ]
    return spark.createDataFrame(rows, "rule_id string, offer_category string, points double")


def band_expr(cfg: Config, score_col: str = "risk_score"):
    b = cfg["scoring"]["bands"]
    s = F.col(score_col)
    return (
        F.when(s >= b["critical"], "Critical")
        .when(s >= b["high"], "High")
        .when(s >= b["medium"], "Medium")
        .when(s >= b["low"], "Low")
        .otherwise("None")
    )


def score_subscribers(hits: DataFrame, cfg: Config) -> DataFrame:
    """One row per subscriber over all hits supplied (i.e. the scoring window).

    Each day is scored on its own (a rule counts once per day, on the highest-point category
    it fired on) and the subscriber keeps the score of the worst day, so scores do not grow
    with the length of the window. Rules 1-3 measure the same behaviour (88% overlap), so
    their combined points are capped. max_days_hit is the number of days with any hit.
    """
    spark = hits.sparkSession
    scored = hits.join(_points_df(spark, cfg), on=["rule_id", "offer_category"], how="left")
    per_rule = scored.groupBy("subscriber", "usage_date", "rule_id").agg(
        F.max("points").alias("points"),
        F.max("multiple").alias("max_multiple"),
    )
    is_vol = F.col("rule_id").isin(*VOLUME_RULES)
    cap = float(cfg["scoring"]["volume_rules_cap"])
    per_day = (
        per_rule.groupBy("subscriber", "usage_date").agg(
            F.sum(F.when(is_vol, F.col("points"))).alias("volume_points_raw"),
            F.sum(F.when(~is_vol, F.col("points"))).alias("other_points"),
            F.sort_array(F.collect_list("rule_id")).alias("rules_hit"),
            F.max("max_multiple").alias("max_multiple"),
        )
        .fillna(0.0, subset=["volume_points_raw", "other_points"])
        .withColumn("volume_points", F.least(F.col("volume_points_raw"), F.lit(cap)))
        .withColumn("risk_score", F.least(F.col("volume_points") + F.col("other_points"),
                                         F.lit(float(cfg["scoring"]["max_score"]))))
    )
    by_sub = Window.partitionBy("subscriber")
    worst_day = Window.partitionBy("subscriber").orderBy(F.desc("risk_score"), F.desc("usage_date"))
    return (
        per_day.withColumn("max_days_hit", F.count(F.lit(1)).over(by_sub))
        .withColumn("max_multiple", F.max("max_multiple").over(by_sub))
        .withColumn("rn", F.row_number().over(worst_day))
        .filter("rn = 1")
        .withColumn("n_rules_hit", F.size("rules_hit"))
        .withColumn("risk_band", band_expr(cfg))
        .drop("rn", "usage_date", "volume_points_raw")
    )


def build_features(scores: DataFrame, daily: DataFrame, hits: DataFrame, cfg: Config) -> DataFrame:
    """Subscriber-level feature table, the input contract for phase-2 anomaly / supervised
    models. Behavioural features come from silver, rule features from the scored hits."""
    behaviour = daily.groupBy("subscriber").agg(
        F.countDistinct("usage_date").alias("active_days"),
        F.avg("total_gb").alias("avg_daily_total_gb"),
        F.max("total_gb").alias("max_daily_total_gb"),
        F.stddev("total_gb").alias("std_daily_total_gb"),
        F.avg("upload_gb").alias("avg_daily_upload_gb"),
        F.avg("ul_dl_ratio").alias("avg_ul_dl_ratio"),
        F.max("ul_dl_ratio").alias("max_ul_dl_ratio"),
        F.countDistinct("primary_offer").alias("n_primary_offers"),
        F.max("supp_offer_count").alias("max_supp_offer_count"),
        F.max((F.col("offer_category") == "ADDON").cast("int")).alias("uses_addon"),
    )
    # dominant primary offer / segment = the pair carrying the most volume for the subscriber
    w = Window.partitionBy("subscriber").orderBy(F.desc("vol"))
    dominant = (
        daily.groupBy("subscriber", "primary_offer", "customer_segment")
        .agg(F.sum("total_gb").alias("vol"))
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .select("subscriber", "primary_offer", "customer_segment")
    )
    # one pass over the hits: flagged days plus a hit count per rule (conditional counts, not a
    # pivot, because Spark Connect rejects count("*") inside pivot)
    rule_cols = [f"{r}_hits" for r in ALL_RULES]
    hit_counts = hits.groupBy("subscriber").agg(
        F.countDistinct("usage_date").alias("flagged_days"),
        *[F.sum(F.when(F.col("rule_id") == r, 1).otherwise(0)).alias(f"{r}_hits") for r in ALL_RULES],
    )
    out = (
        behaviour.join(dominant, "subscriber", "left")
        .join(scores, "subscriber", "left")
        .join(hit_counts, "subscriber", "left")
        .withColumn("flag_rate", F.coalesce(F.col("flagged_days"), F.lit(0)) / F.col("active_days"))
        .fillna(0, subset=["risk_score", "n_rules_hit", "flagged_days", *rule_cols])
        .fillna({"risk_band": "None"})
    )
    return add_relative_features(out, cfg)


def add_relative_features(df: DataFrame, cfg: Config) -> DataFrame:
    """Compare each subscriber with the median of the same primary offer. Offers with fewer
    than model.cohort_min_size subscribers fall back to the global median."""
    min_n = cfg["model"]["cohort_min_size"]
    cols = {"total": "avg_daily_total_gb", "max_total": "max_daily_total_gb",
            "upload": "avg_daily_upload_gb"}

    def medians(group_cols):
        return df.groupBy(*group_cols).agg(
            F.count("*").alias("n"),
            *[F.percentile_approx(c, 0.5, 10000).alias(f"med_{k}") for k, c in cols.items()],
        )

    glob = medians([]).collect()[0]
    out = df.join(medians(["primary_offer"]), "primary_offer", "left")
    for k, c in cols.items():
        med = F.when(F.col("n") >= min_n, F.col(f"med_{k}")).otherwise(
            F.lit(float(glob[f"med_{k}"] or 0.0))
        )
        out = out.withColumn(f"{k}_rel", F.col(c) / F.when(med > 0, med))
    return out.drop("n", *[f"med_{k}" for k in cols])