"""Runtime settings, read once from environment variables."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _csv(value: str) -> tuple[str, ...]:
    return tuple(v.strip().lower() for v in value.split(",") if v.strip())


def _flag(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


# The decision: one total score from 0 to 1 = RULE_WEIGHT * (rule score / 100) + MODEL_WEIGHT * model percentile.
# Keep these the same as the decision section of conf/config.yml (a test checks it).
RULE_WEIGHT, MODEL_WEIGHT = 0.3, 0.7
BLOCK_SCORE, REVIEW_SCORE = 0.85, 0.75

_DECISION_COLUMNS = (
    "subscriber", "action", "priority", "requires_human_approval", "combined_score", "risk_score", "risk_band", "rules_hit",
    "anomaly_score", "anomaly_pct", "top_feature", "top_feature_z", "rule_level", "model_level", "reason", "primary_offer",
    "customer_segment",
)


@dataclass(frozen=True)
class Settings:
    data_source: str = "demo"          # "databricks" or "demo"
    catalog: str = "fraud_detection"
    gold_schema: str = "gold"
    silver_schema: str = "silver"
    secure_schema: str = "secure"
    http_path: str = ""
    cache_ttl_s: int = 300
    min_group_size: int = 30           # smaller groups show counts but no rates
    demask_enabled: bool = False
    demask_users: tuple[str, ...] = ()
    demask_admins: tuple[str, ...] = ()
    demask_daily_limit: int = 20
    admins: tuple[str, ...] = ()       # always approved as admin; if empty, access control is off
    export_row_limit: int = 50_000
    demask_batch_limit: int = 500
    demo_user: str = "analyst@example.com"

    def __post_init__(self) -> None:
        # names are placed into SQL text, so they must be plain identifiers
        for name in (self.catalog, self.gold_schema, self.silver_schema, self.secure_schema):
            if not _IDENT.match(name):
                raise ValueError(f"invalid SQL identifier: {name!r}")
        if self.data_source not in {"databricks", "demo"}:
            raise ValueError(f"data_source must be 'databricks' or 'demo', got {self.data_source!r}")
        if self.data_source == "databricks" and not self.http_path:
            raise ValueError("DATABRICKS_HTTP_PATH or DATABRICKS_WAREHOUSE_ID is required")

    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"

    @property
    def decisions(self) -> str:
        table = self.table(self.gold_schema, "fraud_decisions")
        if self.data_source != "databricks":
            return table
        # The app works the decision out from the two scores, so it matches the pipeline even before the pipeline is re-run
        # (older runs used a table of levels and also wrote MONITOR). BLOCK, REVIEW or NORMAL by the total score.
        cols = ", ".join(c for c in _DECISION_COLUMNS if c not in ("action", "combined_score", "requires_human_approval"))
        total = f"({RULE_WEIGHT} * least(coalesce(risk_score, 0) / 100.0, 1.0) + {MODEL_WEIGHT} * coalesce(anomaly_pct, 0))"
        return (
            f"(SELECT {cols}, combined_score, "
            f"CASE WHEN combined_score >= {BLOCK_SCORE} THEN 'BLOCK' WHEN combined_score >= {REVIEW_SCORE} THEN 'REVIEW' ELSE 'NORMAL' END AS action, "
            f"combined_score >= {BLOCK_SCORE} AS requires_human_approval "
            f"FROM (SELECT {cols}, {total} AS combined_score FROM {table}))"
        )

    @property
    def features(self) -> str:
        return self.table(self.gold_schema, "subscriber_features")

    @property
    def hits(self) -> str:
        return self.table(self.gold_schema, "rule_hits")

    @property
    def daily(self) -> str:
        return self.table(self.silver_schema, "daily_usage")

    @property
    def clean(self) -> str:
        """Row-level usage, which keeps the supplementary (add-on) offer on each row."""
        return self.table(self.silver_schema, "ocs_usage_clean")

    @property
    def mapping(self) -> str:
        return self.table(self.secure_schema, "msisdn_mapping")

    @property
    def offers(self) -> str:
        return self.table(self.gold_schema, "offer_names")

    @property
    def users(self) -> str:
        return self.table(self.gold_schema, "app_users")

    @property
    def activity(self) -> str:
        return self.table(self.gold_schema, "app_activity")

    @property
    def audit(self) -> str:
        return self.table(self.gold_schema, "demask_audit")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        warehouse = env.get("DATABRICKS_WAREHOUSE_ID", "")
        http_path = env.get("DATABRICKS_HTTP_PATH") or (
            f"/sql/1.0/warehouses/{warehouse}" if warehouse else ""
        )
        default_source = "databricks" if env.get("DATABRICKS_HOST") else "demo"
        return cls(
            data_source=env.get("FV_DATA_SOURCE", default_source).lower(),
            catalog=env.get("FV_CATALOG", "fraud_detection"),
            http_path=http_path,
            cache_ttl_s=int(env.get("FV_CACHE_TTL_S", "300")),
            min_group_size=int(env.get("FV_MIN_GROUP_SIZE", "30")),
            demask_enabled=_flag(env.get("FV_DEMASK_ENABLED")),
            demask_users=_csv(env.get("FV_DEMASK_USERS", "")),
            demask_admins=_csv(env.get("FV_DEMASK_ADMINS", "")),
            demask_daily_limit=int(env.get("FV_DEMASK_DAILY_LIMIT", "20")),
            admins=_csv(env.get("FV_ADMINS", "")),
            export_row_limit=int(env.get("FV_EXPORT_ROW_LIMIT", "50000")),
            demask_batch_limit=int(env.get("FV_DEMASK_BATCH_LIMIT", "500")),
            demo_user=env.get("FV_DEMO_USER", "analyst@example.com"),
        )
