"""All SQL used by the dashboard. Aggregation happens in the warehouse; the app only ever
receives small result sets.

Every value goes through `?` parameters. The only text placed into SQL are table names from
`Settings` (validated identifiers) and group columns from the `GROUP_COLUMNS` whitelist.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pandas as pd

from ..domain import GROUP_COLUMNS, ID_PATTERN, PERIOD_SCORING, RULE_INFO
from ..settings import Settings
from .access_store import AccessStoreMixin
from .analytics import AnalyticsMixin
from .clients import SqlClient

_ID = re.compile(ID_PATTERN)


# Set once by Repository so the filters can reach the daily usage table.
DAILY_TABLE: dict[str, str | None] = {"name": None}


# Set once by Repository: the decisions and rule-hits tables, so a chosen period can be scored from its own hits.
DECISION_TABLES: dict[str, str | None] = {"decisions": None, "hits": None}


def _day(v: date) -> str:
    return v.strftime("%Y-%m-%d")  # digits and dashes only, so it is safe to place in the SQL text


def _per_day_sql(days: str) -> str:
    """One row per subscriber and day with the points of the volume rules (r01-r03, capped later) and of the other rules."""
    sc = PERIOD_SCORING
    vol = ", ".join(f"'{r}'" for r in sc["volume_rules"])
    points = "CASE h.rule_id " + " ".join(
        f"WHEN '{r}' THEN CASE WHEN upper(h.offer_category) = 'ADDON' THEN {i['points_addon']} ELSE {i['points_base']} END"
        for r, i in RULE_INFO.items()) + " ELSE 0 END"
    return (
        "SELECT r.subscriber AS subscriber, r.usage_date AS usage_date, "
        f"coalesce(sum(CASE WHEN r.rule_id IN ({vol}) THEN r.points ELSE 0 END), 0) AS vol_raw, "
        f"coalesce(sum(CASE WHEN r.rule_id NOT IN ({vol}) THEN r.points ELSE 0 END), 0) AS other, "
        "array_sort(array_agg(r.rule_id)) AS rules_hit FROM ("
        f"SELECT h.subscriber AS subscriber, h.usage_date AS usage_date, h.rule_id AS rule_id, "
        f"max(CAST({points} AS DOUBLE)) AS points FROM {DECISION_TABLES['hits']} h WHERE 1 = 1{days} "
        "GROUP BY h.subscriber, h.usage_date, h.rule_id) r GROUP BY r.subscriber, r.usage_date")


def day_total_sql(date_from: date | None, date_to: date | None) -> str:
    """Per subscriber and day: the rule part (30% of that day's own rule score) of the total score, 0 to 0.3."""
    sc = PERIOD_SCORING
    days = ""
    if date_from:
        days += f" AND h.usage_date >= DATE '{_day(date_from)}'"
    if date_to:
        days += f" AND h.usage_date <= DATE '{_day(date_to)}'"
    score = f"least(least(p.vol_raw, {sc['volume_rules_cap']}) + p.other, {sc['max_score']})"
    return (f"(SELECT p.subscriber AS subscriber, p.usage_date AS usage_date, "
            f"{sc['rule_weight']} * least({score} / 100.0, 1.0) AS rule_part FROM ({_per_day_sql(days)}) p)")


def period_decisions(date_from: date | None, date_to: date | None) -> str:
    """The decisions table as it would be if only the rule hits of the chosen days were scored.

    Same method as the pipeline (scoring.py, decision.py): each day is scored on its own, a rule counts once per day,
    rules 1-3 are capped together, the subscriber keeps the worst day, and total = rule weight * rule score + model
    weight * model percentile. The model percentile is the one stored for the whole window.
    """
    sc = PERIOD_SCORING
    days = ""
    if date_from:
        days += f" AND h.usage_date >= DATE '{_day(date_from)}'"
    if date_to:
        days += f" AND h.usage_date <= DATE '{_day(date_to)}'"
    per_day = _per_day_sql(days)
    day_score = f"least(least(p.vol_raw, {sc['volume_rules_cap']}) + p.other, {sc['max_score']})"
    worst = (
        "SELECT q.subscriber AS subscriber, q.risk_score AS risk_score, q.rules_hit AS rules_hit FROM ("
        f"SELECT p.subscriber AS subscriber, p.rules_hit AS rules_hit, {day_score} AS risk_score, "
        f"row_number() OVER (PARTITION BY p.subscriber ORDER BY {day_score} DESC, p.usage_date DESC) AS rn FROM ({per_day}) p) q WHERE q.rn = 1")
    band = " ".join(f"WHEN u.risk_score >= {lo} THEN '{name}'" for name, lo in sc["bands"])
    high, medium = dict(sc["bands"])["High"], dict(sc["bands"])["Medium"]
    stage1 = (
        "SELECT d0.subscriber AS subscriber, d0.customer_segment AS customer_segment, d0.primary_offer AS primary_offer, "
        "d0.anomaly_score AS anomaly_score, d0.anomaly_pct AS anomaly_pct, d0.top_feature AS top_feature, "
        "d0.top_feature_z AS top_feature_z, CAST(coalesce(w.risk_score, 0) AS DOUBLE) AS risk_score, w.rules_hit AS rules_hit, "
        f"coalesce(d0.anomaly_pct, 0) AS pct FROM {DECISION_TABLES['decisions']} d0 LEFT JOIN ({worst}) w ON d0.subscriber = w.subscriber")
    stage2 = (
        "SELECT u.*, "
        f"CASE {band} ELSE 'None' END AS risk_band, "
        f"CASE WHEN u.risk_score >= {high} THEN 2 WHEN u.risk_score >= {medium} THEN 1 ELSE 0 END AS rule_level, "
        f"CASE WHEN u.pct >= {sc['model_top_pct']} THEN 2 WHEN u.pct >= {sc['model_high_pct']} THEN 1 ELSE 0 END AS model_level, "
        f"{sc['rule_weight']} * least(u.risk_score / 100.0, 1.0) + {sc['model_weight']} * u.pct AS combined_score "
        f"FROM ({stage1}) u")
    return (
        "(SELECT v.*, "
        f"CASE WHEN v.combined_score >= {sc['block_score']} THEN 'BLOCK' WHEN v.combined_score >= {sc['review_score']} "
        "THEN 'REVIEW' ELSE 'NORMAL' END AS action, "
        "CASE WHEN v.rule_level = 2 AND v.model_level >= 1 THEN 1 WHEN v.rule_level + v.model_level >= 3 THEN 2 ELSE 3 END AS priority, "
        f"(v.combined_score >= {sc['block_score']}) AS requires_human_approval, "
        "concat('rule_score=', CAST(round(v.risk_score, 1) AS STRING), ' (', v.risk_band, ') for the chosen dates; model_pct=', "
        "CAST(round(v.pct, 4) AS STRING), ' top_feature=', coalesce(v.top_feature, '')) AS reason "
        f"FROM ({stage2}) v)")


@dataclass(frozen=True)
class Filters:
    segments: tuple[str, ...] = ()
    packages: tuple[str, ...] = ()
    actions: tuple[str, ...] = ()
    date_from: date | None = None
    date_to: date | None = None

    def decisions(self) -> str:
        """The table (or, when dates are chosen, the scored-for-those-days subquery) to use as `d`."""
        if (self.date_from or self.date_to) and DECISION_TABLES["hits"]:
            return period_decisions(self.date_from, self.date_to)
        return DECISION_TABLES["decisions"]

    def day_totals(self) -> str | None:
        """Each day's own total score per subscriber, or None when there is no rule-hit table to score from."""
        return day_total_sql(self.date_from, self.date_to) if DECISION_TABLES["hits"] else None

    def decision_clause(self, alias: str = "d") -> tuple[str, list[Any]]:
        """AND-clauses on the decisions table (segment, package, action)."""
        sql, params = "", []
        if (self.date_from or self.date_to) and DAILY_TABLE["name"]:
            # A decision is one row per subscriber, so the days chosen keep the subscribers who used the service in them.
            day_sql, day_params = self.date_clause("x")
            sql += f" AND {alias}.subscriber IN (SELECT x.subscriber FROM {DAILY_TABLE['name']} x WHERE 1 = 1{day_sql})"
            params.extend(day_params)
        for column, values in (
            ("customer_segment", self.segments),
            ("primary_offer", self.packages),
            ("action", self.actions),
        ):
            if values:
                sql += f" AND {alias}.{column} IN ({', '.join('?' * len(values))})"
                params.extend(values)
        return sql, params

    def date_clause(self, alias: str = "h") -> tuple[str, list[Any]]:
        sql, params = "", []
        if self.date_from:
            sql += f" AND {alias}.usage_date >= ?"
            params.append(self.date_from)
        if self.date_to:
            sql += f" AND {alias}.usage_date <= ?"
            params.append(self.date_to)
        return sql, params


def _num(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """Warehouse decimals arrive as Decimal objects; make them plain floats."""
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def check_id(value: str) -> str:
    value = (value or "").strip()
    if not _ID.match(value):
        raise ValueError("Subscriber id must be 3-64 letters, digits, '_' or '-'.")
    return value


class Repository(AnalyticsMixin, AccessStoreMixin):
    def __init__(self, client: SqlClient, settings: Settings) -> None:
        self._c = client
        self._s = settings
        DAILY_TABLE["name"] = settings.daily
        DECISION_TABLES.update(decisions=settings.decisions, hits=settings.hits)

    # ------------------------------------------------------------------ overview
    def freshness(self) -> dict[str, Any]:
        df = self._c.query(
            f"SELECT min(usage_date) AS first_date, max(usage_date) AS last_date, "
            f"count(DISTINCT usage_date) AS days FROM {self._s.daily}"
        )
        row = df.iloc[0] if not df.empty else None
        if row is None or pd.isna(row["last_date"]):
            return {"first_date": None, "last_date": None, "days": 0, "dates": []}
        listed = self._c.query(f"SELECT DISTINCT usage_date AS d FROM {self._s.daily} ORDER BY 1")
        return {
            "first_date": pd.Timestamp(row["first_date"]).date(),
            "last_date": pd.Timestamp(row["last_date"]).date(),
            "days": int(row["days"]),
            "dates": [pd.Timestamp(v).date().isoformat() for v in listed["d"]],
        }

    def offer_names(self) -> pd.DataFrame:
        """Package code -> raw name. The `offer_names` view when it exists, otherwise the names the usage rows carry."""
        try:
            names = self._c.query(f"SELECT offer_code, offer_name FROM {self._s.offers}")
            if not names.empty:
                return names
        except Exception:  # noqa: BLE001  (the view is optional; the usage rows have the same names)
            pass
        return self._c.query(
            f"SELECT primary_offer AS offer_code, max(primary_offer_name) AS offer_name FROM {self._s.clean} "
            "WHERE primary_offer IS NOT NULL AND primary_offer_name IS NOT NULL GROUP BY 1 "
            f"UNION ALL SELECT supp_offer, max(supplementary_offer_name) FROM {self._s.clean} "
            "WHERE supp_offer IS NOT NULL AND supplementary_offer_name IS NOT NULL GROUP BY 1")

    def filter_options(self) -> dict[str, list[str]]:
        seg = self._c.query(
            f"SELECT DISTINCT customer_segment AS v FROM {self._s.decisions} "
            "WHERE customer_segment IS NOT NULL ORDER BY 1"
        )
        pkg = self._c.query(
            f"SELECT primary_offer AS v, count(*) AS n FROM {self._s.decisions} "
            "WHERE primary_offer IS NOT NULL GROUP BY 1 ORDER BY n DESC, v LIMIT 500"
        )
        return {"segments": seg["v"].astype(str).tolist(), "packages": pkg["v"].astype(str).tolist()}

    def kpis(self, f: Filters) -> dict[str, int]:
        where, params = f.decision_clause()
        df = self._c.query(
            "SELECT count(*) AS subscribers, "
            "count_if(d.action = 'BLOCK') AS block, count_if(d.action = 'REVIEW') AS review, "
            "count_if(d.action = 'NORMAL') AS normal, "
            "count_if(d.risk_band IN ('Critical', 'High')) AS high_risk, "
            "count_if(d.risk_score > 0) AS rule_flagged "
            f"FROM {f.decisions()} d WHERE 1 = 1{where}",
            params,
        )
        return {k: int(v) if pd.notna(v) else 0 for k, v in df.iloc[0].items()}

    def action_counts(self, f: Filters) -> pd.DataFrame:
        where, params = f.decision_clause()
        df = self._c.query(
            f"SELECT d.action AS action, count(*) AS subscribers FROM {f.decisions()} d "
            f"WHERE 1 = 1{where} GROUP BY 1",
            params,
        )
        return _num(df, ["subscribers"])

    def band_counts(self, f: Filters) -> pd.DataFrame:
        where, params = f.decision_clause()
        df = self._c.query(
            f"SELECT d.risk_band AS risk_band, count(*) AS subscribers FROM {f.decisions()} d "
            f"WHERE 1 = 1{where} GROUP BY 1",
            params,
        )
        return _num(df, ["subscribers"])

    def rule_summary(self, f: Filters) -> pd.DataFrame:
        dwhere, dparams = f.decision_clause()
        twhere, tparams = f.date_clause("h")
        df = self._c.query(
            "SELECT h.rule_id AS rule_id, count(*) AS hits, "
            "count(DISTINCT h.subscriber) AS subscribers "
            f"FROM {self._s.hits} h JOIN {f.decisions()} d ON h.subscriber = d.subscriber "
            f"WHERE 1 = 1{dwhere}{twhere} GROUP BY 1 ORDER BY 1",
            dparams + tparams,
        )
        return _num(df, ["hits", "subscribers"])

    def hits_by_date(self, f: Filters) -> pd.DataFrame:
        dwhere, dparams = f.decision_clause()
        twhere, tparams = f.date_clause("h")
        df = self._c.query(
            "SELECT h.usage_date AS usage_date, h.rule_id AS rule_id, "
            "count(*) AS hits, count(DISTINCT h.subscriber) AS subscribers "
            f"FROM {self._s.hits} h JOIN {f.decisions()} d ON h.subscriber = d.subscriber "
            f"WHERE 1 = 1{dwhere}{twhere} GROUP BY 1, 2 ORDER BY 1, 2",
            dparams + tparams,
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["hits", "subscribers"])

    # ------------------------------------------------------------------ subscribers
    def breakdown(self, by: str, f: Filters) -> pd.DataFrame:
        """Subscribers, flagged counts and average scores per package or segment."""
        if by not in GROUP_COLUMNS:
            raise ValueError(f"cannot group by {by!r}")
        where, params = f.decision_clause()
        df = self._c.query(
            f"SELECT d.{by} AS grp, count(*) AS subscribers, "
            "count_if(d.action <> 'NORMAL') AS flagged, "
            "count_if(d.action = 'BLOCK') AS block, count_if(d.action = 'REVIEW') AS review, "
            "avg(d.risk_score) AS avg_risk_score, max(d.risk_score) AS max_risk_score, "
            "avg(d.anomaly_pct) AS avg_anomaly_pct, avg(s.avg_daily_total_gb) AS avg_daily_gb "
            f"FROM {f.decisions()} d LEFT JOIN {self._s.features} s ON d.subscriber = s.subscriber "
            f"WHERE d.{by} IS NOT NULL{where} GROUP BY 1",
            params,
        )
        return _num(df, ["subscribers", "flagged", "block", "review",
                         "avg_risk_score", "max_risk_score", "avg_anomaly_pct", "avg_daily_gb"])

    def priority_list(self, f: Filters, limit: int = 200) -> pd.DataFrame:
        where, params = f.decision_clause()
        n = max(1, min(int(limit), 5000))
        df = self._c.query(
            "SELECT d.subscriber AS subscriber, d.action AS action, d.priority AS priority, "
            "d.combined_score AS combined_score, d.risk_score AS risk_score, d.risk_band AS risk_band, "
            "d.anomaly_pct AS anomaly_pct, d.top_feature AS top_feature, d.rules_hit AS rules_hit, "
            "d.primary_offer AS primary_offer, d.customer_segment AS customer_segment, d.reason AS reason "
            f"FROM {f.decisions()} d WHERE d.action IN ('BLOCK', 'REVIEW'){where} "
            f"ORDER BY d.priority, d.combined_score DESC, d.subscriber LIMIT {n}",
            params,
        )
        return _num(df, ["priority", "combined_score", "risk_score", "anomaly_pct"])

    def search_subscribers(self, prefix: str, limit: int = 25) -> pd.DataFrame:
        prefix = check_id(prefix)
        df = self._c.query(
            "SELECT d.subscriber AS subscriber, d.action AS action, d.risk_band AS risk_band, "
            "d.risk_score AS risk_score, d.primary_offer AS primary_offer "
            f"FROM {self._s.decisions} d WHERE substr(d.subscriber, 1, ?) = ? "
            f"ORDER BY d.combined_score DESC, d.subscriber LIMIT {max(1, min(int(limit), 100))}",
            [len(prefix), prefix],
        )
        return _num(df, ["risk_score"])

    def subscriber_profile(self, subscriber: str) -> pd.DataFrame:
        sub = check_id(subscriber)
        df = self._c.query(
            "SELECT d.subscriber AS subscriber, d.action AS action, d.priority AS priority, "
            "d.combined_score AS combined_score, d.risk_score AS risk_score, d.risk_band AS risk_band, "
            "d.rules_hit AS rules_hit, d.anomaly_score AS anomaly_score, d.anomaly_pct AS anomaly_pct, "
            "d.top_feature AS top_feature, d.top_feature_z AS top_feature_z, d.reason AS reason, "
            "d.primary_offer AS primary_offer, d.customer_segment AS customer_segment, "
            "d.requires_human_approval AS requires_human_approval, "
            "s.active_days AS active_days, s.avg_daily_total_gb AS avg_daily_total_gb, "
            "s.max_daily_total_gb AS max_daily_total_gb, s.avg_ul_dl_ratio AS avg_ul_dl_ratio, "
            "s.max_supp_offer_count AS max_supp_offer_count "
            f"FROM {self._s.decisions} d LEFT JOIN {self._s.features} s ON d.subscriber = s.subscriber "
            "WHERE d.subscriber = ?",
            [sub],
        )
        return _num(df, ["priority", "combined_score", "risk_score", "anomaly_score", "anomaly_pct",
                         "top_feature_z", "active_days", "avg_daily_total_gb", "max_daily_total_gb",
                         "avg_ul_dl_ratio", "max_supp_offer_count"])

    def subscriber_daily(self, subscriber: str) -> pd.DataFrame:
        sub = check_id(subscriber)
        df = self._c.query(
            "SELECT u.usage_date AS usage_date, u.primary_offer AS primary_offer, "
            "u.offer_category AS offer_category, u.total_gb AS total_gb, u.upload_gb AS upload_gb, "
            "u.download_gb AS download_gb, u.ul_dl_ratio AS ul_dl_ratio, "
            "u.supp_offer_count AS supp_offer_count "
            f"FROM {self._s.daily} u WHERE u.subscriber = ? ORDER BY u.usage_date, u.primary_offer",
            [sub],
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["total_gb", "upload_gb", "download_gb", "ul_dl_ratio", "supp_offer_count"])

    def subscriber_hits(self, subscriber: str) -> pd.DataFrame:
        sub = check_id(subscriber)
        df = self._c.query(
            "SELECT h.usage_date AS usage_date, h.rule_id AS rule_id, h.offer_category AS offer_category, "
            "h.level AS level, h.value AS value, h.threshold AS threshold "
            f"FROM {self._s.hits} h WHERE h.subscriber = ? ORDER BY h.usage_date, h.rule_id",
            [sub],
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["value", "threshold"])

    # ------------------------------------------------------------------ risk analytics
    def score_distribution(self, f: Filters) -> pd.DataFrame:
        where, params = f.decision_clause()
        df = self._c.query(
            "SELECT least(floor(d.risk_score / 10) * 10, 90) AS score_from, count(*) AS subscribers "
            f"FROM {f.decisions()} d WHERE d.risk_score > 0{where} GROUP BY 1 ORDER BY 1",
            params,
        )
        return _num(df, ["score_from", "subscribers"])

    def decision_matrix(self, f: Filters) -> pd.DataFrame:
        where, params = f.decision_clause()
        df = self._c.query(
            "SELECT d.rule_level AS rule_level, d.model_level AS model_level, d.action AS action, "
            f"count(*) AS subscribers FROM {f.decisions()} d WHERE 1 = 1{where} GROUP BY 1, 2, 3",
            params,
        )
        return _num(df, ["rule_level", "model_level", "subscribers"])

    def top_features(self, f: Filters, limit: int = 10) -> pd.DataFrame:
        where, params = f.decision_clause()
        df = self._c.query(
            "SELECT d.top_feature AS top_feature, count(*) AS subscribers "
            f"FROM {f.decisions()} d WHERE d.action IN ('BLOCK', 'REVIEW') "
            f"AND d.top_feature IS NOT NULL{where} GROUP BY 1 ORDER BY subscribers DESC, 1 "
            f"LIMIT {max(1, min(int(limit), 50))}",
            params,
        )
        return _num(df, ["subscribers"])

    def rules_per_subscriber(self, f: Filters) -> pd.DataFrame:
        dwhere, dparams = f.decision_clause()
        twhere, tparams = f.date_clause("h")
        df = self._c.query(
            "SELECT n_rules, count(*) AS subscribers FROM ("
            "SELECT h.subscriber AS subscriber, count(DISTINCT h.rule_id) AS n_rules "
            f"FROM {self._s.hits} h JOIN {f.decisions()} d ON h.subscriber = d.subscriber "
            f"WHERE 1 = 1{dwhere}{twhere} GROUP BY 1) t GROUP BY 1 ORDER BY 1",
            dparams + tparams,
        )
        return _num(df, ["n_rules", "subscribers"])

    # ------------------------------------------------------------------ demasking
    def mapping_available(self) -> bool:
        try:
            self._c.query(f"SELECT 1 FROM {self._s.mapping} LIMIT 1")
            return True
        except Exception:  # noqa: BLE001  (table missing or no access: feature stays off)
            return False

    def lookup_msisdn(self, masked_id: str) -> str | None:
        df = self._c.query(
            f"SELECT msisdn FROM {self._s.mapping} WHERE masked_id = ? LIMIT 1", [check_id(masked_id)]
        )
        return None if df.empty or pd.isna(df.iloc[0, 0]) else str(df.iloc[0, 0])

    def lookup_msisdns(self, masked_ids: list[str]) -> dict[str, str]:
        """Originals for many masked ids; ids without a mapping are simply absent."""
        found: dict[str, str] = {}
        for i in range(0, len(masked_ids), 200):
            chunk = [check_id(m) for m in masked_ids[i:i + 200]]
            df = self._c.query(
                f"SELECT masked_id, msisdn FROM {self._s.mapping} "
                f"WHERE masked_id IN ({', '.join('?' * len(chunk))})", chunk)
            found.update({str(r.masked_id): str(r.msisdn) for r in df.itertuples() if pd.notna(r.msisdn)})
        return found

    def write_audit_many(self, user: str, subscribers: list[str], reason: str, ticket: str, outcome: str) -> None:
        now = datetime.utcnow()
        for i in range(0, len(subscribers), 50):
            chunk = subscribers[i:i + 50]
            values = ", ".join(["(?, ?, ?, ?, ?, ?)"] * len(chunk))
            self._c.execute(
                f"INSERT INTO {self._s.audit} VALUES {values}",
                [v for sub in chunk for v in (now, user, sub, reason, ticket, outcome)])

    def ensure_audit_table(self) -> None:
        self._c.execute(
            f"CREATE TABLE IF NOT EXISTS {self._s.audit} ("
            "event_ts TIMESTAMP, user_email STRING, subscriber STRING, "
            "reason STRING, ticket STRING, outcome STRING)"
        )

    def write_audit(self, user: str, subscriber: str, reason: str, ticket: str, outcome: str,
                    when: datetime | None = None) -> None:
        self._c.execute(
            f"INSERT INTO {self._s.audit} VALUES (?, ?, ?, ?, ?, ?)",
            [when or datetime.utcnow(), user, subscriber, reason, ticket, outcome],
        )

    def reveals_since(self, user: str, since: datetime) -> int:
        df = self._c.query(
            f"SELECT count(*) AS n FROM {self._s.audit} "
            "WHERE user_email = ? AND outcome = 'REVEALED' AND event_ts >= ?",
            [user, since],
        )
        return int(df.iloc[0, 0]) if not df.empty and pd.notna(df.iloc[0, 0]) else 0

    def recent_audit(self, user: str | None, limit: int = 100) -> pd.DataFrame:
        sql = (f"SELECT event_ts, user_email, subscriber, reason, ticket, outcome FROM {self._s.audit}")
        params: list[Any] = []
        if user:
            sql += " WHERE user_email = ?"
            params.append(user)
        sql += f" ORDER BY event_ts DESC LIMIT {max(1, min(int(limit), 1000))}"
        df = self._c.query(sql, params)
        df["event_ts"] = pd.to_datetime(df["event_ts"])
        return df
