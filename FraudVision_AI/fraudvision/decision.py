# ======================================================================
# OLD CODE (decision.py) - FULLY COMMENTED OUT. NEW CODE STARTS BELOW.
# ======================================================================
# """Final action per subscriber from the rule score and the model score.
#
# One total score from 0 to 1 decides:  total = rule_weight * (rule score / 100) + model_weight * model percentile.
#
#   total >= block_score   BLOCK   (a recommendation: it always requires human approval)
#   total >= review_score  REVIEW
#   otherwise              NORMAL
#
# The weights and cut-offs are in config.yml (decision section). They were chosen by testing a grid of
# weights on the real data (see docs); there are no fraud labels yet, so they are not validated.
# The rule level and model level are still kept as columns (they feed priority and the Risk analytics matrix).
# """
#
# from __future__ import annotations
#
# from pyspark.sql import DataFrame
# from pyspark.sql import functions as F
#
# from .config import Config
#
#
# def decide(features: DataFrame, model_scores: DataFrame, cfg: Config) -> DataFrame:
#     d = cfg["decision"]
#     top, high = d["model_top_pct"], d["model_high_pct"]
#
#     df = features.join(
#         model_scores.select(
#             "subscriber", "anomaly_score", "anomaly_pct", "top_feature", "top_feature_z"
#         ),
#         "subscriber",
#         "left",
#     )
#     rule_level = (
#         F.when(F.col("risk_band").isin("Critical", "High"), 2)
#         .when(F.col("risk_band") == "Medium", 1)
#         .otherwise(0)
#     )
#     pct = F.coalesce(F.col("anomaly_pct"), F.lit(0.0))
#     model_level = F.when(pct >= top, 2).when(pct >= high, 1).otherwise(0)
#     df = df.withColumn("rule_level", rule_level).withColumn("model_level", model_level)
#
#     r, m = F.col("rule_level"), F.col("model_level")
#     combined = (
#         d["rule_weight"] * F.least(F.col("risk_score") / 100.0, F.lit(1.0)) + d["model_weight"] * pct
#     )
#     df = df.withColumn("combined_score", combined)
#     action = (
#         F.when(F.col("combined_score") >= d["block_score"], "BLOCK")
#         .when(F.col("combined_score") >= d["review_score"], "REVIEW")
#         .otherwise("NORMAL")
#     )
#     # 1 = work first: strong rules with any model support; 2 = both signals moderate or better
#     priority = (
#         F.when((r == 2) & (m >= 1), 1)
#         .when(r + m >= 3, 2)
#         .otherwise(3)
#     )
#     rules_text = F.when(
#         F.size(F.coalesce(F.col("rules_hit"), F.array().cast("array<string>"))) > 0,
#         F.concat(F.lit("rules: "), F.array_join(F.col("rules_hit"), ",")),
#     )
#     model_text = F.when(
#         F.col("anomaly_pct").isNotNull(),
#         F.concat(
#             F.lit("model_pct="), F.round("anomaly_pct", 4).cast("string"),
#             F.lit(" top_feature="), F.col("top_feature"),
#         ),
#     )
#     reason = F.concat_ws(
#         "; ",
#         rules_text,
#         F.concat(F.lit("rule_score="), F.col("risk_score").cast("string"),
#                  F.lit(" ("), F.col("risk_band"), F.lit(")")),
#         model_text,
#     )
#     return (
#         df.withColumn("action", action)
#         .withColumn("priority", priority)
#         .withColumn("requires_human_approval", F.col("action") == "BLOCK")
#         .withColumn("reason", reason)
#         .select(
#             "subscriber", "action", "priority", "requires_human_approval", "combined_score",
#             "risk_score", "risk_band", "rules_hit", "anomaly_score", "anomaly_pct",
#             "top_feature", "top_feature_z", "rule_level", "model_level", "reason",
#             "primary_offer", "customer_segment",
#         )
#     )

# ======================================================================
# NEW CODE (decision.py)  -- no change needed in this file
# ======================================================================
"""Final action per subscriber from the rule score and the model score.

One total score from 0 to 1 decides:  total = rule_weight * (rule score / 100) + model_weight * model percentile.

  total >= block_score   BLOCK   (a recommendation: it always requires human approval)
  total >= review_score  REVIEW
  otherwise              NORMAL

The weights and cut-offs are in config.yml (decision section). They were chosen by testing a grid of
weights on the real data (see docs); there are no fraud labels yet, so they are not validated.
The rule level and model level are still kept as columns (they feed priority and the Risk analytics matrix).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import Config


def decide(features: DataFrame, model_scores: DataFrame, cfg: Config) -> DataFrame:
    d = cfg["decision"]
    top, high = d["model_top_pct"], d["model_high_pct"]

    df = features.join(
        model_scores.select(
            "subscriber", "anomaly_score", "anomaly_pct", "top_feature", "top_feature_z"
        ),
        "subscriber",
        "left",
    )
    rule_level = (
        F.when(F.col("risk_band").isin("Critical", "High"), 2)
        .when(F.col("risk_band") == "Medium", 1)
        .otherwise(0)
    )
    pct = F.coalesce(F.col("anomaly_pct"), F.lit(0.0))
    model_level = F.when(pct >= top, 2).when(pct >= high, 1).otherwise(0)
    df = df.withColumn("rule_level", rule_level).withColumn("model_level", model_level)

    r, m = F.col("rule_level"), F.col("model_level")
    combined = (
        d["rule_weight"] * F.least(F.col("risk_score") / 100.0, F.lit(1.0)) + d["model_weight"] * pct
    )
    df = df.withColumn("combined_score", combined)
    action = (
        F.when(F.col("combined_score") >= d["block_score"], "BLOCK")
        .when(F.col("combined_score") >= d["review_score"], "REVIEW")
        .otherwise("NORMAL")
    )
    # 1 = work first: strong rules with any model support; 2 = both signals moderate or better
    priority = (
        F.when((r == 2) & (m >= 1), 1)
        .when(r + m >= 3, 2)
        .otherwise(3)
    )
    rules_text = F.when(
        F.size(F.coalesce(F.col("rules_hit"), F.array().cast("array<string>"))) > 0,
        F.concat(F.lit("rules: "), F.array_join(F.col("rules_hit"), ",")),
    )
    model_text = F.when(
        F.col("anomaly_pct").isNotNull(),
        F.concat(
            F.lit("model_pct="), F.round("anomaly_pct", 4).cast("string"),
            F.lit(" top_feature="), F.col("top_feature"),
        ),
    )
    reason = F.concat_ws(
        "; ",
        rules_text,
        F.concat(F.lit("rule_score="), F.col("risk_score").cast("string"),
                 F.lit(" ("), F.col("risk_band"), F.lit(")")),
        model_text,
    )
    return (
        df.withColumn("action", action)
        .withColumn("priority", priority)
        .withColumn("requires_human_approval", F.col("action") == "BLOCK")
        .withColumn("reason", reason)
        .select(
            "subscriber", "action", "priority", "requires_human_approval", "combined_score",
            "risk_score", "risk_band", "rules_hit", "anomaly_score", "anomaly_pct",
            "top_feature", "top_feature_z", "rule_level", "model_level", "reason",
            "primary_offer", "customer_segment",
        )
    )