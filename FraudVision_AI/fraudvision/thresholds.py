"""Gold threshold tables: cohort (rules 1-4), peer (rule 6) and free-unit (rule 5)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .config import Config


def cohort_keys(cfg: Config) -> list[str]:
    keys = ["customer_segment", "primary_offer", "offer_category"]
    return ["usage_date", *keys] if cfg.thr["cohort_includes_date"] else keys


def _pct(col: Column, p: float, acc: int) -> Column:
    return F.percentile_approx(col, p, acc)


def cohort_thresholds(daily: DataFrame, cfg: Config) -> DataFrame:
    """Percentile thresholds per cohort. A threshold is NULL (cohort not scored) when the
    cohort has fewer than min_cohort_size eligible rows for that metric."""
    t = cfg.thr
    acc, vp, rp, min_n = t["percentile_accuracy"], t["volume_percentile"], t["ratio_percentile"], t["min_cohort_size"]

    pos = lambda c: F.when(F.col(c) > 0, F.col(c))  # noqa: E731  (eligible = value > 0)
    agg = daily.groupBy(*cohort_keys(cfg)).agg(
        F.count(pos("total_gb")).alias("n_total"),
        F.count(pos("download_gb")).alias("n_download"),
        F.count(pos("upload_gb")).alias("n_upload"),
        F.count("ul_dl_ratio").alias("n_ratio"),
        _pct(pos("total_gb"), vp, acc).alias("p_total"),
        _pct(pos("download_gb"), vp, acc).alias("p_download"),
        _pct(pos("upload_gb"), vp, acc).alias("p_upload"),
        _pct(F.col("ul_dl_ratio"), rp, acc).alias("p_ratio"),
    )
    for metric in ("total", "download", "upload", "ratio"):
        agg = agg.withColumn(
            f"thr_{metric}",
            F.when(F.col(f"n_{metric}") >= min_n, F.col(f"p_{metric}")),
        ).drop(f"p_{metric}")
    return agg


def peer_thresholds(supp: DataFrame, cfg: Config) -> DataFrame:
    """Peer P99 of supplementary usage per primary offer + supplementary offer + segment."""
    p = cfg.thr["peer"]
    keys = ["customer_segment", "primary_offer", "supp_offer", "offer_category"]
    if cfg.thr["cohort_includes_date"]:
        keys = ["usage_date", *keys]
    agg = supp.groupBy(*keys).agg(
        F.count("*").alias("n_peers"),
        _pct(F.col("total_gb"), p["percentile"], cfg.thr["percentile_accuracy"]).alias("peer_p99"),
    )
    return agg.withColumn(
        "thr_peer", F.when(F.col("n_peers") >= p["min_peer_size"], F.col("peer_p99"))
    ).drop("peer_p99")


def free_unit_thresholds(free: DataFrame, cfg: Config) -> DataFrame:
    """Rule 5: weekly Medium = window x daily P95, weekly High = window x daily P99,
    single-day spike = daily P99.9, per free-unit key."""
    f_cfg = cfg.thr["free_unit"]
    acc, window = cfg.thr["percentile_accuracy"], f_cfg["weekly_window_days"]
    base_units = [u.lower() for u in f_cfg["base_units"]]

    scoped = free.filter(
        (F.col("offer_category") == "ADDON") | F.lower(F.col("free_unit_key")).isin(*base_units)
    )
    return scoped.groupBy("offer_category", "free_unit_key").agg(
        F.count("*").alias("n_rows"),
        (_pct(F.col("free_gb"), f_cfg["medium_percentile"], acc) * window).alias("thr_medium"),
        (_pct(F.col("free_gb"), f_cfg["high_percentile"], acc) * window).alias("thr_high"),
        _pct(F.col("free_gb"), f_cfg["spike_percentile"], acc).alias("thr_spike"),
    )
