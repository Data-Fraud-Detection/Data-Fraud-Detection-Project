"""Aggregate queries for the executive, subscriber-list and risk pages.

Mixed into `Repository`; relies on `self._c` (SQL client) and `self._s` (Settings).
Same rules as the rest of the data layer: values go through `?` parameters, and the only text
placed into SQL are validated table names and whitelisted column names.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import pandas as pd

from ..domain import PERIOD_SCORING

if TYPE_CHECKING:  # avoids a circular import; only used for type hints
    from .repository import Filters

_SEARCH = re.compile(r"^[A-Za-z0-9_-]{3,64}$")

# sort key from the API -> SQL expression (whitelist: the key is never placed into SQL)
SORT_COLUMNS = {
    "total_score": "d.combined_score",
    "risk_score": "d.risk_score",
    "anomaly_pct": "d.anomaly_pct",
    "priority": "d.priority",
    "subscriber": "d.subscriber",
    "action": "d.action",
}


# column in the features table -> label shown to the analyst (names are never taken from user input)
PEER_METRICS = {
    "max_daily_total_gb": "Peak daily usage (GB)",
    "avg_daily_upload_gb": "Average daily upload (GB)",
    "avg_ul_dl_ratio": "Upload / download ratio",
    "max_supp_offer_count": "Supplementary offers per day (max)",
}


def _num(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for col in columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


class SubscriberQuery:
    """Validated parameters of the subscriber list (also used by the exports)."""

    def __init__(self, search: str = "", min_score: float | None = None, max_score: float | None = None,
                 sort: str = "risk_score", descending: bool = True) -> None:
        search = (search or "").strip()
        if search and not _SEARCH.match(search):
            raise ValueError("Search must be 3-64 letters, digits, '_' or '-'.")
        if sort not in SORT_COLUMNS:
            raise ValueError(f"cannot sort by {sort!r}")
        if min_score is not None and max_score is not None and min_score > max_score:
            raise ValueError("Min score is higher than max score.")
        self.search, self.min_score, self.max_score = search, min_score, max_score
        self.sort, self.descending = sort, bool(descending)

    def clause(self) -> tuple[str, list[Any]]:
        sql, params = "", []
        if self.search:
            sql += " AND substr(d.subscriber, 1, ?) = ?"  # exact prefix; LIKE would treat '_' as a wildcard
            params += [len(self.search), self.search]
        if self.min_score is not None:
            sql += " AND d.risk_score >= ?"
            params.append(float(self.min_score))
        if self.max_score is not None:
            sql += " AND d.risk_score <= ?"
            params.append(float(self.max_score))
        return sql, params

    def order(self) -> str:
        direction = "DESC" if self.descending else "ASC"
        # ties on the main column are broken by the model percentile, then by id (stable paging)
        tie = "" if self.sort == "anomaly_pct" else f", d.anomaly_pct {direction} NULLS LAST"
        return f"{SORT_COLUMNS[self.sort]} {direction} NULLS LAST{tie}, d.subscriber"


class AnalyticsMixin:
    # ------------------------------------------------------------------ usage (executive)
    def usage_kpis(self, f: Filters) -> dict[str, float]:
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        df = self._c.query(
            "SELECT count(*) AS records, count(DISTINCT u.subscriber) AS subscribers, "
            "coalesce(sum(u.total_gb), 0) AS total_gb "
            f"FROM {self._s.daily} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE 1 = 1{dw}{tw}",
            dp + tp,
        )
        df = _num(df, ["records", "subscribers", "total_gb"])
        return {k: float(v) if pd.notna(v) else 0.0 for k, v in df.iloc[0].items()}

    def usage_by_day(self, f: Filters) -> pd.DataFrame:
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        df = self._c.query(
            "SELECT u.usage_date AS usage_date, sum(u.total_gb) AS total_gb, "
            "count(DISTINCT u.subscriber) AS subscribers "
            f"FROM {self._s.daily} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE 1 = 1{dw}{tw} GROUP BY 1 ORDER BY 1",
            dp + tp,
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["total_gb", "subscribers"])

    def risk_by_day(self, f: Filters) -> pd.DataFrame:
        """Per day: how many subscribers were high, medium and low risk on that day. A subscriber is placed by that day's own
        total score (30% of the day's rule score + 70% of the model percentile), so a day's bar does not change with the period."""
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        day_scores = f.day_totals()
        if day_scores:
            total = f"(coalesce(t.rule_part, 0) + {PERIOD_SCORING['model_weight']} * coalesce(d.anomaly_pct, 0))"
            join = f"LEFT JOIN {day_scores} t ON u.subscriber = t.subscriber AND u.usage_date = t.usage_date"
            block, review = f"{total} >= {PERIOD_SCORING['block_score']}", f"{total} >= {PERIOD_SCORING['review_score']}"
            high_when, medium_when, low_when = block, f"{review} AND NOT ({block})", f"NOT ({review})"
        else:
            join = ""
            high_when, medium_when, low_when = "d.action = 'BLOCK'", "d.action = 'REVIEW'", "d.action = 'NORMAL'"
        df = self._c.query(
            "SELECT u.usage_date AS usage_date, "
            f"count(DISTINCT CASE WHEN {high_when} THEN u.subscriber END) AS high, "
            f"count(DISTINCT CASE WHEN {medium_when} THEN u.subscriber END) AS medium, "
            f"count(DISTINCT CASE WHEN {low_when} THEN u.subscriber END) AS low "
            f"FROM {self._s.daily} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber {join} "
            f"WHERE 1 = 1{dw}{tw} GROUP BY 1 ORDER BY 1",
            dp + tp,
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["high", "medium", "low"])

    def avg_gb_by_day(self, f: Filters) -> pd.DataFrame:
        """Per day and decision: GB used per subscriber who used the service that day."""
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        df = self._c.query(
            "SELECT u.usage_date AS usage_date, d.action AS action, count(DISTINCT u.subscriber) AS subscribers, "
            "coalesce(sum(u.total_gb), 0) AS total_gb "
            f"FROM {self._s.daily} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE 1 = 1{dw}{tw} GROUP BY 1, 2 ORDER BY 1, 2",
            dp + tp,
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["subscribers", "total_gb"])

    def usage_by_day_package(self, f: Filters, top: int = 5, group: str = "ALL") -> pd.DataFrame:
        """Each day's own top packages by GB (rank 1 = biggest); everything else that day is 'Other' (rank top+1).

        `group` narrows who is counted: ALL subscribers, BLOCK only, or HIGH (BLOCK and REVIEW).
        Packages come from the supplementary offer column: on BASE rows it is the base package, on ADDON rows it is
        the add-on itself (not the subscriber's base package), so the hover can say which one it was.
        """
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        extra = {"BLOCK": " AND d.action = 'BLOCK'", "HIGH": " AND d.action IN ('BLOCK', 'REVIEW')"}.get(group, "")
        n = max(1, min(int(top), 10))
        df = self._c.query(
            "SELECT u.usage_date AS usage_date, u.supp_offer AS package, u.offer_category AS offer_category, "
            "max(u.supplementary_offer_name) AS raw_name, sum(u.up_flux_mb + u.down_flux_mb) / 1024.0 AS total_gb "
            f"FROM {self._s.clean} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE u.supp_offer IS NOT NULL{extra}{dw}{tw} GROUP BY 1, 2, 3",
            dp + tp,
        )
        cols = ["usage_date", "rank", "package", "offer_category", "total_gb", "raw_name"]
        if df.empty:
            return pd.DataFrame(columns=cols)
        df = _num(df, ["total_gb"])
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        df["rank"] = df.groupby("usage_date")["total_gb"].rank(method="first", ascending=False).astype(int)
        named = df[df["rank"] <= n]
        rest = df[df["rank"] > n].groupby("usage_date", as_index=False)["total_gb"].sum()
        rest = rest.assign(rank=n + 1, package="Other", offer_category=None, raw_name=None)
        out = pd.concat([named[cols], rest[cols]], ignore_index=True)
        return out.sort_values(["usage_date", "rank"]).reset_index(drop=True)

    # ------------------------------------------------------------------ subscriber list
    def _list_filters(self, f: Filters) -> tuple[str, list]:
        """Segment, package and decision filters, plus 'had usage in the chosen dates' when a period is set."""
        dw, dp = f.decision_clause()
        uw, up = f.date_clause("u")
        if uw:
            dw += f" AND EXISTS (SELECT 1 FROM {self._s.daily} u WHERE u.subscriber = d.subscriber{uw})"
            dp = dp + up
        return dw, dp

    def subscriber_page(self, f: Filters, q: SubscriberQuery, page: int, size: int) -> tuple[pd.DataFrame, int]:
        dw, dp = self._list_filters(f)
        qw, qp = q.clause()
        size = max(1, min(int(size), 200))
        offset = max(0, int(page)) * size
        total = self._c.query(
            f"SELECT count(*) AS n FROM {f.decisions()} d WHERE 1 = 1{dw}{qw}", dp + qp)
        df = self._c.query(self._list_sql(f, dw, qw, q) + f" LIMIT {size} OFFSET {offset}", dp + qp)
        return _num(df, ["priority", "total_score", "risk_score", "anomaly_pct"]), int(total.iloc[0, 0])

    def subscriber_export(self, f: Filters, q: SubscriberQuery, limit: int) -> pd.DataFrame:
        dw, dp = self._list_filters(f)
        qw, qp = q.clause()
        df = self._c.query(self._list_sql(f, dw, qw, q) + f" LIMIT {max(1, int(limit))}", dp + qp)
        return _num(df, ["priority", "total_score", "risk_score", "anomaly_pct"])

    def _list_sql(self, f: Filters, dw: str, qw: str, q: SubscriberQuery) -> str:
        return (
            "SELECT d.subscriber AS subscriber, d.action AS action, d.priority AS priority, "
            "round(d.combined_score * 100, 1) AS total_score, d.risk_score AS risk_score, d.risk_band AS risk_band, "
            "d.anomaly_pct AS anomaly_pct, d.top_feature AS top_feature, d.rules_hit AS rules_hit, "
            "d.primary_offer AS primary_offer, d.customer_segment AS customer_segment "
            f"FROM {f.decisions()} d WHERE 1 = 1{dw}{qw} ORDER BY {q.order()}"
        )

    # ------------------------------------------------------------------ package risk
    def package_risk(self, f: Filters, min_size: int, limit: int = 15) -> pd.DataFrame:
        dw, dp = f.decision_clause()
        df = self._c.query(
            "SELECT d.primary_offer AS package, count(*) AS subscribers, "
            "count_if(d.risk_score > 0) AS flagged, count_if(d.action IN ('BLOCK', 'REVIEW')) AS high_risk, "
            "avg(CASE WHEN d.risk_score > 0 THEN d.risk_score END) AS avg_flagged_score, "
            "max(d.risk_score) AS max_score "
            f"FROM {f.decisions()} d WHERE d.primary_offer IS NOT NULL{dw} "
            f"GROUP BY 1 HAVING count(*) >= ? ORDER BY high_risk * 1.0 / count(*) DESC, high_risk DESC, 1 "
            f"LIMIT {max(1, min(int(limit), 100))}",
            dp + [int(min_size)],
        )
        return _num(df, ["subscribers", "flagged", "high_risk", "avg_flagged_score", "max_score"])

    def _package_counts(self, f: Filters, block_only: bool, limit: int, count_name: str) -> pd.DataFrame:
        """Subscribers per supplementary offer. That column holds the base package and the add-ons together:
        on BASE rows the supplementary offer is the base package, on ADDON rows it is an add-on."""
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        only = " AND d.action IN ('BLOCK', 'REVIEW')" if block_only else ""
        df = self._c.query(
            "SELECT u.supp_offer AS package, u.offer_category AS offer_category, max(u.supplementary_offer_name) AS raw_name, "
            f"count(DISTINCT u.subscriber) AS {count_name} "
            f"FROM {self._s.clean} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE u.supp_offer IS NOT NULL{only}{dw}{tw} GROUP BY 1, 2 "
            f"ORDER BY {count_name} DESC, 1 LIMIT {max(1, min(int(limit), 50))}",
            dp + tp,
        )
        return _num(df, [count_name])

    def blocked_by_package(self, f: Filters, limit: int = 10) -> pd.DataFrame:
        """High and medium risk (BLOCK or REVIEW) subscribers per base package and per add-on."""
        return self._package_counts(f, True, limit, "blocked")

    def top_packages(self, f: Filters, limit: int = 10) -> pd.DataFrame:
        """Subscribers per base package and per add-on."""
        return self._package_counts(f, False, limit, "subscribers")

    def total_score_bands(self, f: Filters) -> pd.DataFrame:
        """Subscribers per total score band (0-10 ... 90-100) and decision. Total score = 30% rule score + 70% model percentile, 0 to 100."""
        dw, dp = f.decision_clause()
        df = self._c.query(
            "SELECT CAST(least(floor(d.combined_score * 10), 9) AS INT) AS band, d.action AS action, count(*) AS subscribers, "
            "sum(d.risk_score) AS rule_sum, sum(d.anomaly_pct) AS pct_sum, count(d.anomaly_pct) AS pct_n "
            f"FROM {f.decisions()} d WHERE d.combined_score IS NOT NULL{dw} GROUP BY 1, 2",
            dp,
        )
        return _num(df, ["band", "subscribers", "rule_sum", "pct_sum", "pct_n"])

    def decision_summary(self, f: Filters) -> pd.DataFrame:
        """One row per decision: how many, the total score range, and the average rule score and model percentile."""
        dw, dp = f.decision_clause()
        df = self._c.query(
            "SELECT d.action AS action, count(*) AS subscribers, min(d.combined_score) * 100 AS min_total, "
            "max(d.combined_score) * 100 AS max_total, avg(d.risk_score) AS avg_rule_score, avg(d.anomaly_pct) AS avg_model_pct "
            f"FROM {f.decisions()} d WHERE 1 = 1{dw} GROUP BY 1",
            dp,
        )
        return _num(df, ["subscribers", "min_total", "max_total", "avg_rule_score", "avg_model_pct"])

    def high_risk_counts(self, f: Filters) -> pd.DataFrame:
        """Counts behind the decision cards: who to work on first, and how many are in the top band."""
        dw, dp = f.decision_clause()
        df = self._c.query(
            "SELECT count_if(d.priority = 1) AS priority1, count_if(d.risk_band = 'Critical') AS critical "
            f"FROM {f.decisions()} d WHERE 1 = 1{dw}",
            dp,
        )
        return _num(df, ["priority1", "critical"]).fillna(0)   # no rows match: zero, not NULL

    # ------------------------------------------------------------------ fraud patterns
    def traffic_by_action(self, f: Filters) -> pd.DataFrame:
        """How much traffic each decision group uses: the cost of leaving them unchecked."""
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("u")
        df = self._c.query(
            "SELECT d.action AS action, count(DISTINCT u.subscriber) AS subscribers, "
            "coalesce(sum(u.total_gb), 0) AS total_gb "
            f"FROM {self._s.daily} u JOIN {f.decisions()} d ON u.subscriber = d.subscriber "
            f"WHERE 1 = 1{dw}{tw} GROUP BY 1",
            dp + tp,
        )
        return _num(df, ["subscribers", "total_gb"])

    def rule_combinations(self, f: Filters, limit: int = 10) -> pd.DataFrame:
        """Which rules fire together among BLOCK and REVIEW subscribers (counted here, so the SQL stays portable)."""
        dw, dp = f.decision_clause()
        df = self._c.query(
            f"SELECT d.rules_hit AS rules_hit FROM {f.decisions()} d "
            f"WHERE d.action IN ('BLOCK', 'REVIEW'){dw} LIMIT 100000",
            dp,
        )
        counts: dict[tuple[str, ...], int] = {}
        for rules in df["rules_hit"]:
            key = tuple(sorted(rules)) if rules is not None and len(rules) else ()
            counts[key] = counts.get(key, 0) + 1
        top = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[: max(1, min(int(limit), 30))]
        return pd.DataFrame({"rules": [list(k) for k, _ in top], "subscribers": [v for _, v in top]})

    def flagged_days(self, f: Filters) -> pd.DataFrame:
        """How many different days each flagged subscriber hit a rule: one-off spike or repeat behaviour."""
        dw, dp = f.decision_clause()
        tw, tp = f.date_clause("h")
        df = self._c.query(
            "SELECT days, count(*) AS subscribers FROM ("
            "SELECT h.subscriber AS subscriber, count(DISTINCT h.usage_date) AS days "
            f"FROM {self._s.hits} h JOIN {f.decisions()} d ON h.subscriber = d.subscriber "
            f"WHERE 1 = 1{dw}{tw} GROUP BY 1) t GROUP BY 1 ORDER BY 1",
            dp + tp,
        )
        return _num(df, ["days", "subscribers"])

    def peer_comparison(self, subscriber: str) -> pd.DataFrame:
        """One subscriber against everyone on the same package, for four behaviour measures."""
        from .repository import check_id  # local import: repository imports this module

        sub = check_id(subscriber)
        branches = " UNION ALL ".join(
            f"SELECT '{col}' AS metric, me.{col} AS value, count(p.subscriber) AS peers, avg(p.{col}) AS peer_avg, "
            f"max(p.{col}) AS peer_max, avg(CASE WHEN p.{col} <= me.{col} THEN 1.0 ELSE 0.0 END) AS pct_rank "
            f"FROM {self._s.features} p CROSS JOIN me WHERE p.primary_offer = me.primary_offer GROUP BY me.{col}"
            for col in PEER_METRICS
        )
        df = self._c.query(f"WITH me AS (SELECT * FROM {self._s.features} WHERE subscriber = ?) {branches}", [sub])
        return _num(df, ["value", "peers", "peer_avg", "peer_max", "pct_rank"])

    # ------------------------------------------------------------------ one subscriber, package by package
    def subscriber_package_summary(self, subscriber: str) -> pd.DataFrame:
        """For each package the subscriber used: their usage against everyone else on that package."""
        from .repository import check_id  # local import: repository imports this module

        sub = check_id(subscriber)
        df = self._c.query(
            "WITH mine AS ("
            "SELECT primary_offer, max(offer_category) AS offer_category, sum(total_gb) AS total_gb, "
            "sum(upload_gb) AS upload_gb, sum(download_gb) AS download_gb, count(DISTINCT usage_date) AS active_days, "
            "max(total_gb) AS peak_gb "
            f"FROM {self._s.daily} WHERE subscriber = ? AND primary_offer IS NOT NULL GROUP BY primary_offer) "
            "SELECT m.primary_offer AS primary_offer, m.offer_category AS offer_category, m.total_gb AS total_gb, "
            "m.upload_gb AS upload_gb, m.download_gb AS download_gb, m.active_days AS active_days, m.peak_gb AS peak_gb, "
            "count(DISTINCT p.subscriber) AS peers, avg(p.total_gb) AS peer_avg_gb, max(p.total_gb) AS peer_max_gb, "
            "avg(CASE WHEN p.total_gb <= m.peak_gb THEN 1.0 ELSE 0.0 END) AS peak_rank, "
            "sum(p.upload_gb) / nullif(sum(p.total_gb), 0) AS peer_upload_share "
            f"FROM mine m JOIN {self._s.daily} p ON p.primary_offer = m.primary_offer "
            "GROUP BY m.primary_offer, m.offer_category, m.total_gb, m.upload_gb, m.download_gb, m.active_days, m.peak_gb "
            "ORDER BY m.total_gb DESC",
            [sub],
        )
        return _num(df, ["total_gb", "upload_gb", "download_gb", "active_days", "peak_gb", "peers",
                         "peer_avg_gb", "peer_max_gb", "peak_rank", "peer_upload_share"])

    def subscriber_package_days(self, subscriber: str) -> pd.DataFrame:
        """Day by day, per package: the subscriber's GB next to the package average for that day."""
        from .repository import check_id

        sub = check_id(subscriber)
        df = self._c.query(
            "WITH mine AS (SELECT usage_date, primary_offer, sum(total_gb) AS total_gb, sum(upload_gb) AS upload_gb, "
            "sum(download_gb) AS download_gb "
            f"FROM {self._s.daily} WHERE subscriber = ? AND primary_offer IS NOT NULL GROUP BY usage_date, primary_offer) "
            "SELECT m.usage_date AS usage_date, m.primary_offer AS primary_offer, m.total_gb AS total_gb, "
            "m.upload_gb AS upload_gb, m.download_gb AS download_gb, avg(p.total_gb) AS peer_avg_gb "
            f"FROM mine m JOIN {self._s.daily} p ON p.usage_date = m.usage_date AND p.primary_offer = m.primary_offer "
            "GROUP BY m.usage_date, m.primary_offer, m.total_gb, m.upload_gb, m.download_gb "
            "ORDER BY m.usage_date, m.total_gb DESC",
            [sub],
        )
        df["usage_date"] = pd.to_datetime(df["usage_date"])
        return _num(df, ["total_gb", "upload_gb", "download_gb", "peer_avg_gb"])

    def subscriber_supplementary(self, subscriber: str) -> pd.DataFrame:
        """Supplementary offers and add-ons this subscriber used, per day (the base package is a separate table)."""
        from .repository import check_id

        sub = check_id(subscriber)
        df = self._c.query(
            "SELECT usage_date, offer_category, supp_offer AS code, max(supplementary_offer_name) AS raw_name, "
            "sum(up_flux_mb + down_flux_mb) / 1024.0 AS total_gb, sum(up_flux_mb) / 1024.0 AS upload_gb, "
            "sum(down_flux_mb) / 1024.0 AS download_gb "
            f"FROM {self._s.clean} WHERE subscriber = ? AND supp_offer IS NOT NULL "
            "GROUP BY usage_date, offer_category, supp_offer ORDER BY usage_date, total_gb DESC",
            [sub],
        )
        return _num(df, ["total_gb", "upload_gb", "download_gb"])
