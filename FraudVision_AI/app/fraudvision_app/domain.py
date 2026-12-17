"""Domain constants shared by the data layer and the API."""

from __future__ import annotations

# Order matters: most severe first.
ACTIONS = ("BLOCK", "REVIEW", "NORMAL")
BANDS = ("Critical", "High", "Medium", "Low", "None")
RULES = ("r01", "r02", "r03", "r04", "r05", "r06", "r07")

RULE_LABELS = {
    "r01": "R1 Daily usage",
    "r02": "R2 Download",
    "r03": "R3 Upload",
    "r04": "R4 Upload/download ratio",
    "r05": "R5 Free units",
    "r06": "R6 Peer comparison",
    "r07": "R7 Package count",
}

# What each rule measures, its cut-off and its points (base package hit / add-on hit). Mirrors conf/config.yml (scoring and
# thresholds sections); update both together when the weights change.
RULE_INFO = {
    "r01": {"feature": "Daily total usage (GB)", "threshold": "Above P99 of the cohort", "points_base": 1.5, "points_addon": 6.5},
    "r02": {"feature": "Daily download (GB)", "threshold": "Above P99 of the cohort", "points_base": 1.5, "points_addon": 6.5},
    "r03": {"feature": "Daily upload (GB)", "threshold": "Above P99 of the cohort", "points_base": 1.5, "points_addon": 6.5},
    "r04": {"feature": "Upload / download ratio", "threshold": "Above P97, upload at least 1 GB", "points_base": 3, "points_addon": 13},
    "r05": {"feature": "Free-unit usage", "threshold": "Weekly P95 / P99, or daily P99.9", "points_base": 3, "points_addon": 13},
    "r06": {"feature": "Peer comparison, same package", "threshold": "3x P99 of peers (2x add-on)", "points_base": 7.5, "points_addon": 32.5},
    "r07": {"feature": "Supplementary offers per day", "threshold": "3 or more (6 for add-on)", "points_base": 12, "points_addon": 52},
}

# The rest of conf/config.yml (scoring, decision) that is needed to score a chosen period from the rule hits.
PERIOD_SCORING = {
    "volume_rules": ("r01", "r02", "r03"),
    "volume_rules_cap": 19.5,
    "max_score": 100.0,
    "bands": (("Critical", 60.0), ("High", 50.0), ("Medium", 30.0), ("Low", 10.0)),  # lower bounds, checked top-down
    "rule_weight": 0.3,
    "model_weight": 0.7,
    "block_score": 0.85,
    "review_score": 0.75,
    "model_top_pct": 0.99,
    "model_high_pct": 0.95,
}

ACTION_HELP = {
    "BLOCK": "Total score 85 to 100 (30% rule score + 70% model percentile). Needs human approval.",
    "REVIEW": "Total score 75 to 85. An analyst should look at it.",
    "NORMAL": "Total score below 75. No action.",
}

# model_level / rule_level -> readable names for the decision matrix
RULE_LEVELS = {2: "Critical / High", 1: "Medium", 0: "Low / none"}
MODEL_LEVELS = {2: "Model top 1%", 1: "Model top 1-5%", 0: "Model normal"}

# Columns that can be used to group the subscriber base. Whitelisted because the name is
# placed into SQL text.
GROUP_COLUMNS = {"primary_offer": "Package", "customer_segment": "Customer segment"}

ID_PATTERN = r"^[A-Za-z0-9_-]{3,64}$"
