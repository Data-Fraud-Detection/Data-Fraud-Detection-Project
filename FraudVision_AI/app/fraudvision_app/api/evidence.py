"""Plain-language evidence for one subscriber: why it was flagged and how strong the case looks.

Pure functions (no database), so they are easy to test. The strength label is a reading aid
for the analyst, not a verdict: a high score is a lead, not proof of fraud.
"""

from __future__ import annotations

from typing import Any

import pandas as pd

from ..data.analytics import PEER_METRICS
from ..domain import RULE_LABELS
from ..settings import BLOCK_SCORE, REVIEW_SCORE

EXTREME_RANK = 0.99      # higher than 99% of peers on the same package
EXTREME_MULTIPLE = 3.0   # and at least 3x the package average


def peer_rows(peers: pd.DataFrame) -> list[dict[str, Any]]:
    rows = []
    for r in peers.itertuples():
        avg = float(r.peer_avg) if pd.notna(r.peer_avg) else None
        value = float(r.value) if pd.notna(r.value) else None
        multiple = value / avg if value is not None and avg else None
        rows.append({
            "metric": r.metric, "label": PEER_METRICS.get(r.metric, r.metric), "value": value, "peer_avg": avg,
            "peer_max": float(r.peer_max) if pd.notna(r.peer_max) else None, "multiple": multiple,
            "percentile": float(r.pct_rank) * 100 if pd.notna(r.pct_rank) else None, "peers": int(r.peers),
            "extreme": bool(value is not None and multiple is not None and r.pct_rank >= EXTREME_RANK
                            and multiple >= EXTREME_MULTIPLE and r.peers >= 30),
        })
    return rows


def build_evidence(profile: dict[str, Any], hits: pd.DataFrame, peers: list[dict[str, Any]]) -> dict[str, Any]:
    points, bullets = 0, []
    active = int(profile.get("active_days") or 0)
    rules = list(profile.get("rules_hit") or [])
    hit_days = int(hits["usage_date"].nunique()) if not hits.empty else 0

    if rules:
        names = ", ".join(RULE_LABELS.get(r, r) for r in rules)
        bullets.append(f"{len(rules)} rule(s) hit: {names}.")
        points += 1 if len(rules) >= 3 else 0
    else:
        bullets.append("No rule was hit.")

    if hit_days:
        every = active and hit_days >= active and active > 1
        bullets.append(f"Rules fired on {hit_days} of {active or '?'} active day(s)"
                       + (" - every day, so this is repeated behaviour, not a one-off." if every else "."))
        points += 1 if every else 0

    worst = _worst_hit(hits)
    if worst:
        bullets.append(worst)

    extreme = [p for p in peers if p["extreme"]]
    for p in extreme:
        bullets.append(f"{p['label']} is {p['multiple']:.1f}x the package average and higher than "
                       f"{p['percentile']:.1f}% of {p['peers']:,} subscribers on the same package.")
    points += 1 if extreme else 0

    total = profile.get("combined_score")
    if total is not None:
        bullets.append(f"Total score {100 * float(total):.1f} out of 100 (30% rule score + 70% model percentile). "
                       f"BLOCK starts at {100 * BLOCK_SCORE:g}, REVIEW at {100 * REVIEW_SCORE:g}.")

    pct = profile.get("anomaly_pct")
    if pct is not None and pct >= 0.99:
        bullets.append("The anomaly model puts this behaviour in the top 1% of all subscribers.")
        points += 1
    if profile.get("risk_band") in ("Critical", "High"):
        points += 1

    strength = "Strong" if points >= 4 else "Moderate" if points >= 2 else "Weak"
    return {
        "strength": strength, "points": points, "bullets": bullets, "peers": peers,
        "note": "A high score is a lead, not proof. Check the account before acting.",
    }


def _worst_hit(hits: pd.DataFrame) -> str | None:
    if hits.empty:
        return None
    h = hits.dropna(subset=["value", "threshold"])
    h = h[h["threshold"] > 0]
    if h.empty:
        return None
    h = h.assign(multiple=h["value"] / h["threshold"]).sort_values("multiple", ascending=False).iloc[0]
    return (f"Biggest breach: {RULE_LABELS.get(h['rule_id'], h['rule_id'])} reached {h['value']:,.2f} against a limit of "
            f"{h['threshold']:,.2f} ({h['multiple']:.1f}x).")


def package_rows(summary: pd.DataFrame) -> list[dict[str, Any]]:
    """Per-package analytics for one subscriber, with simple readable flags."""
    rows = []
    for r in summary.itertuples():
        days = int(r.active_days) if pd.notna(r.active_days) else 0
        avg_day = float(r.total_gb) / days if days else None
        mult = avg_day / float(r.peer_avg_gb) if avg_day is not None and r.peer_avg_gb else None
        peak_mult = float(r.peak_gb) / float(r.peer_avg_gb) if r.peer_avg_gb else None
        rank = float(r.peak_rank) * 100 if pd.notna(r.peak_rank) else None
        share = float(r.upload_gb) / float(r.total_gb) if r.total_gb else None
        rows.append({
            "primary_offer": r.primary_offer, "offer_category": r.offer_category, "total_gb": float(r.total_gb),
            "upload_gb": float(r.upload_gb), "download_gb": float(r.download_gb), "active_days": days,
            "avg_daily_gb": avg_day, "peak_gb": float(r.peak_gb), "peers": int(r.peers),
            "peer_avg_gb": float(r.peer_avg_gb) if pd.notna(r.peer_avg_gb) else None,
            "avg_multiple": mult, "peak_multiple": peak_mult, "peak_percentile": rank,
            "upload_share": share,
            "peer_upload_share": float(r.peer_upload_share) if pd.notna(r.peer_upload_share) else None,
            "extreme": bool(peak_mult is not None and rank is not None and rank >= EXTREME_RANK * 100
                            and peak_mult >= EXTREME_MULTIPLE and r.peers >= 30),
        })
    return rows
