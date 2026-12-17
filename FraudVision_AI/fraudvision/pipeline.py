# ======================================================================
# OLD CODE (pipeline.py) - FULLY COMMENTED OUT. NEW CODE STARTS BELOW.
# ======================================================================
# """Orchestration of the pipeline stages. Notebooks / jobs call these thin wrappers.
#
# Every stage is incremental and cheap to re-run:
#   bronze  Auto Loader checkpoint -> only new files are read
#   silver  only bronze files not yet in silver are cleaned; only their dates are re-aggregated
#   gold    only dates not yet in gold.processed_dates get thresholds and rule hits; subscriber
#           scores and features are rebuilt over a bounded rolling window
# Nothing is cached (serverless compute does not support persist), and a stage with no new
# data returns before running any job.
# """
#
# from __future__ import annotations
#
# from datetime import date, timedelta
#
# from pyspark.sql import DataFrame, SparkSession
# from pyspark.sql import functions as F
#
# from . import bronze, rules, scoring, silver, thresholds
# from .config import Config
# from .io import append_table, ensure_schemas, optimize_table, table_exists, write_table
#
#
# def run_bronze(spark: SparkSession, cfg: Config) -> None:
#     ensure_schemas(spark, cfg["catalog"], cfg["schemas"])
#     spark.sql(
#         f"CREATE VOLUME IF NOT EXISTS {cfg['catalog']}.{cfg['schemas']['bronze']}"
#         f".{cfg['source']['checkpoint_volume']}"
#     )
#     bronze.ingest(spark, cfg)
#
#
# # ---------------------------------------------------------------- silver (incremental)
# def run_silver(spark: SparkSession, cfg: Config) -> dict:
#     """Clean only the bronze files that silver has not seen, then re-aggregate only their dates."""
#     ensure_schemas(spark, cfg["catalog"], cfg["schemas"])
#     clean_t = cfg.table("silver", "ocs_usage_clean")
#     quar_t = cfg.table("silver", "ocs_usage_quarantine")
#
#     bronze_all = spark.table(cfg.table("bronze", bronze.BRONZE_TABLE))
#     new_files = bronze_all.select("_source_file").distinct()
#     for t in (clean_t, quar_t):
#         if table_exists(spark, t):
#             new_files = new_files.join(spark.table(t).select("_source_file").distinct(), "_source_file", "left_anti")
#     # pin the file list now: the clean table changes as we write, so the anti-join must not be re-evaluated
#     files = [r["_source_file"] for r in new_files.collect()]
#     if not files:
#         print("silver: no new bronze files, nothing to do")
#         return {"files": [], "dates": []}
#     raw = bronze_all.filter(F.col("_source_file").isin(files))
#
#     valid, bad = silver.clean(raw, cfg)
#     append_table(valid, clean_t, partition_by="usage_date")
#     append_table(bad, quar_t)
#
#     # read back only the rows just written, to profile them and to find the dates to rebuild
#     new_clean = spark.table(clean_t).filter(F.col("_source_file").isin(files))
#     append_table(silver.null_report(new_clean, cfg), cfg.table("silver", "column_null_report"))
#     dates = [r["usage_date"] for r in new_clean.select("usage_date").distinct().collect()]
#
#     # rebuild the daily tables for those dates only, from everything silver holds for them
#     day = spark.table(clean_t).filter(F.col("usage_date").isin(dates))
#     write_table(silver.daily_usage(day, cfg), cfg.table("silver", "daily_usage"), "usage_date")
#     write_table(silver.daily_supp_usage(day, cfg), cfg.table("silver", "daily_supp_usage"), "usage_date")
#     write_table(silver.daily_free_units(day, cfg), cfg.table("silver", "daily_free_units"), "usage_date")
#
#     if cfg["processing"]["optimize_after_write"]:
#         optimize_table(spark, clean_t, "subscriber")
#     print(f"silver: processed {len(files)} file(s), dates {sorted(str(d) for d in dates)}")
#     return {"files": files, "dates": sorted(dates)}
#
#
# # ---------------------------------------------------------------- gold (incremental)
# def _processed_dates_table(cfg: Config) -> str:
#     return cfg.table("gold", "processed_dates")
#
#
# def _dates_to_process(spark: SparkSession, cfg: Config, start: str | None, end: str | None) -> list[date]:
#     silver_dates = spark.table(cfg.table("silver", "daily_usage")).select("usage_date").distinct()
#     if start or end:  # manual reprocessing of an explicit range
#         if start:
#             silver_dates = silver_dates.filter(F.col("usage_date") >= F.lit(start).cast("date"))
#         if end:
#             silver_dates = silver_dates.filter(F.col("usage_date") <= F.lit(end).cast("date"))
#     elif table_exists(spark, _processed_dates_table(cfg)):
#         silver_dates = silver_dates.join(
#             spark.table(_processed_dates_table(cfg)).select("usage_date"), "usage_date", "left_anti"
#         )
#     return sorted(r["usage_date"] for r in silver_dates.collect())
#
#
# def _on(df: DataFrame, dates: list[date]) -> DataFrame:
#     return df.filter(F.col("usage_date").isin(dates))
#
#
# def _between(df: DataFrame, first: date, last: date) -> DataFrame:
#     return df.filter((F.col("usage_date") >= F.lit(first)) & (F.col("usage_date") <= F.lit(last)))
#
#
# def run_gold(
#     spark: SparkSession,
#     cfg: Config,
#     start_date: str | None = None,
#     end_date: str | None = None,
# ) -> dict:
#     """Thresholds and rule hits for new dates only; scores and features over a rolling window.
#
#     start_date / end_date force a re-run of that range (for example after changing a rule)."""
#     new_dates = _dates_to_process(spark, cfg, start_date, end_date)
#     if not new_dates:
#         print("gold: no new dates, nothing to do")
#         return {"dates": []}
#     first, last = new_dates[0], new_dates[-1]
#     proc = cfg["processing"]
#     window_days = proc["rolling_window_days"]
#     per_date = cfg.thr["cohort_includes_date"]
#     # per-date cohorts only need the new dates; rolling cohorts need the trailing window
#     thr_first = first if per_date else last - timedelta(days=window_days - 1)
#
#     daily_all = spark.table(cfg.table("silver", "daily_usage"))
#     supp_all = spark.table(cfg.table("silver", "daily_supp_usage"))
#     free_all = spark.table(cfg.table("silver", "daily_free_units"))
#
#     daily_new, supp_new = _on(daily_all, new_dates), _on(supp_all, new_dates)
#     daily_thr = daily_new if per_date else _between(daily_all, thr_first, last)
#     supp_thr = supp_new if per_date else _between(supp_all, thr_first, last)
#     free_thr_in = _between(free_all, last - timedelta(days=window_days - 1), last)
#     # the weekly free-unit rule needs the 6 days before the first new date
#     free_scope = _between(free_all, first - timedelta(days=cfg.thr["free_unit"]["weekly_window_days"] - 1), last)
#
#     part = "usage_date" if per_date else None
#     write_table(thresholds.cohort_thresholds(daily_thr, cfg), cfg.table("gold", "cohort_thresholds"), part)
#     write_table(thresholds.peer_thresholds(supp_thr, cfg), cfg.table("gold", "peer_thresholds"), part)
#     write_table(thresholds.free_unit_thresholds(free_thr_in, cfg), cfg.table("gold", "free_unit_thresholds"))
#
#     # read the thresholds back instead of recomputing the percentiles a second time
#     cohort_thr = spark.table(cfg.table("gold", "cohort_thresholds"))
#     peer_thr = spark.table(cfg.table("gold", "peer_thresholds"))
#     free_thr = spark.table(cfg.table("gold", "free_unit_thresholds"))
#     if per_date:
#         cohort_thr, peer_thr = _on(cohort_thr, new_dates), _on(peer_thr, new_dates)
#
#     hits = rules.with_multiple(
#         rules.volume_rules(daily_new, cohort_thr, cfg)
#         .unionByName(_on(rules.free_unit_rule(free_scope, free_thr, cfg), new_dates))
#         .unionByName(rules.peer_rule(supp_new, peer_thr, cfg))
#         .unionByName(rules.supp_count_rule(supp_new, cfg))
#     )
#     write_table(hits, cfg.table("gold", "rule_hits"), partition_by="usage_date")
#
#     # zero-download / positive-upload cases get their own review path (ratio is undefined)
#     write_table(
#         daily_new.filter("zero_dl_pos_ul").select(
#             "subscriber", "usage_date", "customer_segment", "primary_offer", "offer_category", "upload_gb"
#         ),
#         cfg.table("gold", "zero_download_review"),
#         partition_by="usage_date",
#     )
#
#     _rebuild_subscriber_tables(spark, cfg, window_days)
#
#     stamp = spark.createDataFrame([(d,) for d in new_dates], "usage_date date").withColumn(
#         "processed_at", F.current_timestamp()
#     )
#     if (start_date or end_date) and table_exists(spark, _processed_dates_table(cfg)):
#         # a forced re-run must not duplicate its state rows
#         listed = ", ".join(f"DATE'{d}'" for d in new_dates)
#         spark.sql(f"DELETE FROM {_processed_dates_table(cfg)} WHERE usage_date IN ({listed})")
#     append_table(stamp, _processed_dates_table(cfg))
#
#     if proc["optimize_after_write"]:
#         optimize_table(spark, cfg.table("gold", "rule_hits"), "subscriber")
#     print(f"gold: processed dates {[str(d) for d in new_dates]}")
#     return {"dates": new_dates}
#
#
# def _rebuild_subscriber_tables(spark: SparkSession, cfg: Config, window_days: int) -> None:
#     """Scores and features over the trailing window ending at the latest silver date. Only hits
#     and daily rows inside the window are read, so cost stays flat as history grows."""
#     latest = spark.table(cfg.table("silver", "daily_usage")).agg(F.max("usage_date")).collect()[0][0]
#     start = latest - timedelta(days=window_days - 1)
#     daily_w = _between(spark.table(cfg.table("silver", "daily_usage")), start, latest)
#     hits_w = _between(spark.table(cfg.table("gold", "rule_hits")), start, latest)
#     scores = scoring.score_subscribers(hits_w, cfg)
#     write_table(scores, cfg.table("gold", "subscriber_risk"))
#     write_table(scoring.build_features(scores, daily_w, hits_w, cfg), cfg.table("gold", "subscriber_features"))
#
#
# # ---------------------------------------------------------------- phase 2: model and decisions
# def _model_path(cfg: Config) -> str:
#     m = cfg["model"]
#     return f"/Volumes/{cfg['catalog']}/{cfg['schemas']['gold']}/{m['model_volume']}/{m['model_file']}"
#
#
# def run_train(spark: SparkSession, cfg: Config) -> dict:
#     """Fit the Isolation Forest on gold.subscriber_features and store it in a UC volume.
#     Run on demand (first time, or when behaviour has shifted), not on every data load."""
#     import joblib  # imported lazily so bronze/silver/gold do not need scikit-learn
#
#     from . import model
#
#     log_cols, plain_cols = model.feature_columns(cfg)
#     spark.sql(
#         f"CREATE VOLUME IF NOT EXISTS {cfg['catalog']}.{cfg['schemas']['gold']}.{cfg['model']['model_volume']}"
#     )
#     pdf = (
#         spark.table(cfg.table("gold", "subscriber_features"))
#         .select("subscriber", *log_cols, *plain_cols)
#         .toPandas()
#     )
#     bundle = model.fit(pdf, cfg)
#     joblib.dump(bundle, _model_path(cfg))
#
#     try:  # experiment tracking is best effort; the volume copy above is the source of truth
#         import mlflow
#
#         with mlflow.start_run(run_name="isolation_forest"):
#             mlflow.log_params({k: v for k, v in cfg["model"].items() if not isinstance(v, list)})
#             mlflow.log_param("trained_rows", bundle["trained_rows"])
#             mlflow.log_param("features", ",".join(log_cols + plain_cols))
#     except Exception as exc:  # noqa: BLE001
#         print(f"mlflow logging skipped: {exc}")
#     print(f"trained on {bundle['trained_rows']:,} subscribers -> {_model_path(cfg)}")
#     return bundle
#
#
# def run_score(spark: SparkSession, cfg: Config) -> None:
#     """Score every subscriber in the current feature window with the stored model."""
#     import joblib
#
#     from . import model
#
#     bundle = joblib.load(_model_path(cfg))
#     cols = bundle["log_cols"] + bundle["plain_cols"]
#     pdf = spark.table(cfg.table("gold", "subscriber_features")).select("subscriber", *cols).toPandas()
#     write_table(spark.createDataFrame(model.score(pdf, bundle)), cfg.table("gold", "subscriber_model_scores"))
#
#
# def run_decisions(spark: SparkSession, cfg: Config) -> None:
#     """Combine the rule score and the model score into BLOCK / REVIEW / NORMAL."""
#     from . import decision
#
#     out = decision.decide(
#         spark.table(cfg.table("gold", "subscriber_features")),
#         spark.table(cfg.table("gold", "subscriber_model_scores")),
#         cfg,
#     )
#     write_table(out, cfg.table("gold", "fraud_decisions"))

# ======================================================================
# NEW CODE (pipeline.py)  -- "upload_gb" removed from zero_download_review
# ======================================================================
"""Orchestration of the pipeline stages. Notebooks / jobs call these thin wrappers.

Every stage is incremental and cheap to re-run:
  bronze  Auto Loader checkpoint -> only new files are read
  silver  only bronze files not yet in silver are cleaned; only their dates are re-aggregated
  gold    only dates not yet in gold.processed_dates get thresholds and rule hits; subscriber
          scores and features are rebuilt over a bounded rolling window
Nothing is cached (serverless compute does not support persist), and a stage with no new
data returns before running any job.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import bronze, rules, scoring, silver, thresholds
from .config import Config
from .io import append_table, ensure_schemas, optimize_table, table_exists, write_table


def run_bronze(spark: SparkSession, cfg: Config) -> None:
    ensure_schemas(spark, cfg["catalog"], cfg["schemas"])
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {cfg['catalog']}.{cfg['schemas']['bronze']}"
        f".{cfg['source']['checkpoint_volume']}"
    )
    bronze.ingest(spark, cfg)


# ---------------------------------------------------------------- silver (incremental)
def run_silver(spark: SparkSession, cfg: Config) -> dict:
    """Clean only the bronze files that silver has not seen, then re-aggregate only their dates."""
    ensure_schemas(spark, cfg["catalog"], cfg["schemas"])
    clean_t = cfg.table("silver", "ocs_usage_clean")
    quar_t = cfg.table("silver", "ocs_usage_quarantine")

    bronze_all = spark.table(cfg.table("bronze", bronze.BRONZE_TABLE))
    new_files = bronze_all.select("_source_file").distinct()
    for t in (clean_t, quar_t):
        if table_exists(spark, t):
            new_files = new_files.join(spark.table(t).select("_source_file").distinct(), "_source_file", "left_anti")
    # pin the file list now: the clean table changes as we write, so the anti-join must not be re-evaluated
    files = [r["_source_file"] for r in new_files.collect()]
    if not files:
        print("silver: no new bronze files, nothing to do")
        return {"files": [], "dates": []}
    raw = bronze_all.filter(F.col("_source_file").isin(files))

    valid, bad = silver.clean(raw, cfg)
    append_table(valid, clean_t, partition_by="usage_date")
    append_table(bad, quar_t)

    # read back only the rows just written, to profile them and to find the dates to rebuild
    new_clean = spark.table(clean_t).filter(F.col("_source_file").isin(files))
    append_table(silver.null_report(new_clean, cfg), cfg.table("silver", "column_null_report"))
    dates = [r["usage_date"] for r in new_clean.select("usage_date").distinct().collect()]

    # rebuild the daily tables for those dates only, from everything silver holds for them
    day = spark.table(clean_t).filter(F.col("usage_date").isin(dates))
    write_table(silver.daily_usage(day, cfg), cfg.table("silver", "daily_usage"), "usage_date")
    write_table(silver.daily_supp_usage(day, cfg), cfg.table("silver", "daily_supp_usage"), "usage_date")
    write_table(silver.daily_free_units(day, cfg), cfg.table("silver", "daily_free_units"), "usage_date")

    if cfg["processing"]["optimize_after_write"]:
        optimize_table(spark, clean_t, "subscriber")
    print(f"silver: processed {len(files)} file(s), dates {sorted(str(d) for d in dates)}")
    return {"files": files, "dates": sorted(dates)}


# ---------------------------------------------------------------- gold (incremental)
def _processed_dates_table(cfg: Config) -> str:
    return cfg.table("gold", "processed_dates")


def _dates_to_process(spark: SparkSession, cfg: Config, start: str | None, end: str | None) -> list[date]:
    silver_dates = spark.table(cfg.table("silver", "daily_usage")).select("usage_date").distinct()
    if start or end:  # manual reprocessing of an explicit range
        if start:
            silver_dates = silver_dates.filter(F.col("usage_date") >= F.lit(start).cast("date"))
        if end:
            silver_dates = silver_dates.filter(F.col("usage_date") <= F.lit(end).cast("date"))
    elif table_exists(spark, _processed_dates_table(cfg)):
        silver_dates = silver_dates.join(
            spark.table(_processed_dates_table(cfg)).select("usage_date"), "usage_date", "left_anti"
        )
    return sorted(r["usage_date"] for r in silver_dates.collect())


def _on(df: DataFrame, dates: list[date]) -> DataFrame:
    return df.filter(F.col("usage_date").isin(dates))


def _between(df: DataFrame, first: date, last: date) -> DataFrame:
    return df.filter((F.col("usage_date") >= F.lit(first)) & (F.col("usage_date") <= F.lit(last)))


def run_gold(
    spark: SparkSession,
    cfg: Config,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    """Thresholds and rule hits for new dates only; scores and features over a rolling window.

    start_date / end_date force a re-run of that range (for example after changing a rule)."""
    new_dates = _dates_to_process(spark, cfg, start_date, end_date)
    if not new_dates:
        print("gold: no new dates, nothing to do")
        return {"dates": []}
    first, last = new_dates[0], new_dates[-1]
    proc = cfg["processing"]
    window_days = proc["rolling_window_days"]
    per_date = cfg.thr["cohort_includes_date"]
    # per-date cohorts only need the new dates; rolling cohorts need the trailing window
    thr_first = first if per_date else last - timedelta(days=window_days - 1)

    daily_all = spark.table(cfg.table("silver", "daily_usage"))
    supp_all = spark.table(cfg.table("silver", "daily_supp_usage"))
    free_all = spark.table(cfg.table("silver", "daily_free_units"))

    daily_new, supp_new = _on(daily_all, new_dates), _on(supp_all, new_dates)
    daily_thr = daily_new if per_date else _between(daily_all, thr_first, last)
    supp_thr = supp_new if per_date else _between(supp_all, thr_first, last)
    free_thr_in = _between(free_all, last - timedelta(days=window_days - 1), last)
    # the weekly free-unit rule needs the 6 days before the first new date
    free_scope = _between(free_all, first - timedelta(days=cfg.thr["free_unit"]["weekly_window_days"] - 1), last)

    part = "usage_date" if per_date else None
    write_table(thresholds.cohort_thresholds(daily_thr, cfg), cfg.table("gold", "cohort_thresholds"), part)
    write_table(thresholds.peer_thresholds(supp_thr, cfg), cfg.table("gold", "peer_thresholds"), part)
    write_table(thresholds.free_unit_thresholds(free_thr_in, cfg), cfg.table("gold", "free_unit_thresholds"))

    # read the thresholds back instead of recomputing the percentiles a second time
    cohort_thr = spark.table(cfg.table("gold", "cohort_thresholds"))
    peer_thr = spark.table(cfg.table("gold", "peer_thresholds"))
    free_thr = spark.table(cfg.table("gold", "free_unit_thresholds"))
    if per_date:
        cohort_thr, peer_thr = _on(cohort_thr, new_dates), _on(peer_thr, new_dates)

    hits = rules.with_multiple(
        rules.volume_rules(daily_new, cohort_thr, cfg)
        .unionByName(_on(rules.free_unit_rule(free_scope, free_thr, cfg), new_dates))
        .unionByName(rules.peer_rule(supp_new, peer_thr, cfg))
        .unionByName(rules.supp_count_rule(supp_new, cfg))
    )
    write_table(hits, cfg.table("gold", "rule_hits"), partition_by="usage_date")

    # zero-download / positive-upload cases get their own review path (ratio is undefined)
    write_table(
        daily_new.filter("zero_dl_pos_ul").select(
            "subscriber", "usage_date", "customer_segment", "primary_offer", "offer_category"
        ),
        cfg.table("gold", "zero_download_review"),
        partition_by="usage_date",
    )

    _rebuild_subscriber_tables(spark, cfg, window_days)

    stamp = spark.createDataFrame([(d,) for d in new_dates], "usage_date date").withColumn(
        "processed_at", F.current_timestamp()
    )
    if (start_date or end_date) and table_exists(spark, _processed_dates_table(cfg)):
        # a forced re-run must not duplicate its state rows
        listed = ", ".join(f"DATE'{d}'" for d in new_dates)
        spark.sql(f"DELETE FROM {_processed_dates_table(cfg)} WHERE usage_date IN ({listed})")
    append_table(stamp, _processed_dates_table(cfg))

    if proc["optimize_after_write"]:
        optimize_table(spark, cfg.table("gold", "rule_hits"), "subscriber")
    print(f"gold: processed dates {[str(d) for d in new_dates]}")
    return {"dates": new_dates}


def _rebuild_subscriber_tables(spark: SparkSession, cfg: Config, window_days: int) -> None:
    """Scores and features over the trailing window ending at the latest silver date. Only hits
    and daily rows inside the window are read, so cost stays flat as history grows."""
    latest = spark.table(cfg.table("silver", "daily_usage")).agg(F.max("usage_date")).collect()[0][0]
    start = latest - timedelta(days=window_days - 1)
    daily_w = _between(spark.table(cfg.table("silver", "daily_usage")), start, latest)
    hits_w = _between(spark.table(cfg.table("gold", "rule_hits")), start, latest)
    scores = scoring.score_subscribers(hits_w, cfg)
    write_table(scores, cfg.table("gold", "subscriber_risk"))
    write_table(scoring.build_features(scores, daily_w, hits_w, cfg), cfg.table("gold", "subscriber_features"))


# ---------------------------------------------------------------- phase 2: model and decisions
def _model_path(cfg: Config) -> str:
    m = cfg["model"]
    return f"/Volumes/{cfg['catalog']}/{cfg['schemas']['gold']}/{m['model_volume']}/{m['model_file']}"


def run_train(spark: SparkSession, cfg: Config) -> dict:
    """Fit the Isolation Forest on gold.subscriber_features and store it in a UC volume.
    Run on demand (first time, or when behaviour has shifted), not on every data load."""
    import joblib  # imported lazily so bronze/silver/gold do not need scikit-learn

    from . import model

    log_cols, plain_cols = model.feature_columns(cfg)
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {cfg['catalog']}.{cfg['schemas']['gold']}.{cfg['model']['model_volume']}"
    )
    pdf = (
        spark.table(cfg.table("gold", "subscriber_features"))
        .select("subscriber", *log_cols, *plain_cols)
        .toPandas()
    )
    bundle = model.fit(pdf, cfg)
    joblib.dump(bundle, _model_path(cfg))

    try:  # experiment tracking is best effort; the volume copy above is the source of truth
        import mlflow

        with mlflow.start_run(run_name="isolation_forest"):
            mlflow.log_params({k: v for k, v in cfg["model"].items() if not isinstance(v, list)})
            mlflow.log_param("trained_rows", bundle["trained_rows"])
            mlflow.log_param("features", ",".join(log_cols + plain_cols))
    except Exception as exc:  # noqa: BLE001
        print(f"mlflow logging skipped: {exc}")
    print(f"trained on {bundle['trained_rows']:,} subscribers -> {_model_path(cfg)}")
    return bundle


def run_score(spark: SparkSession, cfg: Config) -> None:
    """Score every subscriber in the current feature window with the stored model."""
    import joblib

    from . import model

    bundle = joblib.load(_model_path(cfg))
    cols = bundle["log_cols"] + bundle["plain_cols"]
    pdf = spark.table(cfg.table("gold", "subscriber_features")).select("subscriber", *cols).toPandas()
    write_table(spark.createDataFrame(model.score(pdf, bundle)), cfg.table("gold", "subscriber_model_scores"))


def run_decisions(spark: SparkSession, cfg: Config) -> None:
    """Combine the rule score and the model score into BLOCK / REVIEW / NORMAL."""
    from . import decision

    out = decision.decide(
        spark.table(cfg.table("gold", "subscriber_features")),
        spark.table(cfg.table("gold", "subscriber_model_scores")),
        cfg,
    )
    write_table(out, cfg.table("gold", "fraud_decisions"))