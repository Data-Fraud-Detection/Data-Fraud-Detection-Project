# FraudVision AI

Medallion-architecture (Databricks / Delta / Unity Catalog) fraud-detection pipeline for SLT OCS
daily data-usage records. Phase 1 = rules + thresholds + risk scoring. Phase 2 = anomaly and
supervised models on `gold.subscriber_features`.

## Architecture

| Layer | Table | Content |
|---|---|---|
| Bronze | `bronze.ocs_usage` | Raw Auto Loader ingest (strings + lineage), append-only |
| Silver | `silver.ocs_usage_clean` / `_quarantine` | Typed, validated rows / rejected rows with reason |
| Silver | `silver.daily_usage` | customer x date x segment x primary offer x BASE/ADDON, volumes in one unit, guarded UL/DL ratio |
| Silver | `silver.daily_supp_usage`, `silver.daily_free_units` | Inputs for rules 5-7 |
| Gold | `gold.cohort_thresholds`, `peer_thresholds`, `free_unit_thresholds` | Percentile thresholds (cohort < min size = not scored) |
| Gold | `gold.rule_hits` | Long format: one row per rule hit (rule, value, threshold, multiple) |
| Gold | `gold.subscriber_risk` | Score (rules 1-3 capped at 15), band, rules hit |
| Gold | `gold.subscriber_features` | Model-ready feature table (phase 2 input) |
| Gold | `gold.zero_download_review` | Zero-download / positive-upload cases (ratio undefined) |
| Gold | `gold.subscriber_model_scores` | Isolation Forest anomaly score, percentile, most deviating feature |
| Gold | `gold.fraud_decisions` | Final action: BLOCK (needs human approval) / REVIEW / MONITOR / NORMAL, with reasons |

Rules and thresholds follow `docs/reference/` (Report 2 recommendations): P99 cohort for rules 1-3,
P97 ratio with 1 MiB download and 1 GB upload floors, free-unit weekly/spike thresholds, peer
3x/2x P99, supplementary count base >= 3 / add-on >= 6. All values are in `conf/config.yml`.

## Decision matrix (rule level x model level)

| Rules \ Model | top 1% | top 1-5% | normal |
|---|---|---|---|
| Critical / High | BLOCK (human approval) | REVIEW (priority) | REVIEW |
| Medium | REVIEW | REVIEW | MONITOR |
| Low / none | REVIEW | MONITOR | NORMAL |

The Isolation Forest uses behaviour features only (rule hits are excluded on purpose) and is stored
in the `gold.models` volume. Import order for Databricks: `databricks_import/01` ... `06`.

## Layout

    databricks.yml        bundle (dev / prod targets)
    resources/jobs.yml    bronze -> silver -> gold job
    conf/config.yml       columns, unit, thresholds, scoring
    src/fraudvision/      package: bronze, silver, thresholds, rules, scoring, pipeline
    notebooks/            thin Databricks entry points
    tests/                pytest + local Spark
    docs/reference/       source reports

## Run

    pip install -e ".[dev]" && pytest
    databricks bundle validate && databricks bundle deploy -t dev
    databricks bundle run fraudvision_daily -t dev

## Open items before production

1. **Raw column names are assumed** - confirm and edit `columns:` in `conf/config.yml`.
2. **Free-unit columns** (`free_unit_type`, `free_unit_bytes`) are assumed; rule 5 needs them.
3. **Unit**: default GiB (Rule 05 documented thresholds were GiB). Reports 2/3 use decimal GB.
4. **Absolute volume floors** for rules 1-3 are disabled (0) until calibrated on 30-90 days of data.
5. Set `cohort_includes_date: false` once a rolling history window is loaded (one-day cohorts are a pilot).
6. Output is an investigation lead, not proof of fraud; feed confirmed outcomes back as labels for phase 2.
