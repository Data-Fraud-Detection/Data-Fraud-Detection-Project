"""Synthetic data in the same tables and columns as the real gold/silver layers.

Used for the local demo and the tests. Decisions follow the same matrix as
`src/fraudvision/decision.py`, so the demo behaves like the real pipeline output.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from ..settings import BLOCK_SCORE, MODEL_WEIGHT, REVIEW_SCORE, RULE_WEIGHT, Settings
from .clients import DuckDbClient

PACKAGES = [
    ("Web Pro 500", "BASE", "Consumer"), ("Fibre Home 100", "BASE", "Consumer"),
    ("Business Lite", "BASE", "SME"), ("Business Max", "BASE", "SME"),
    ("Student Net", "BASE", "Consumer"), ("Night Pack", "ADDON", "Consumer"),
    ("Data Boost 50", "ADDON", "Consumer"), ("Corporate Pool", "BASE", "Enterprise"),
]
FEATURES = ["max_daily_total_gb", "avg_ul_dl_ratio", "max_supp_offer_count", "avg_daily_upload_gb"]
DEMO_DATES = pd.to_datetime(["2026-10-25", "2026-10-26", "2026-10-27"])


def _band(score: float, bands: dict[str, int]) -> str:
    for name in ("critical", "high", "medium", "low"):
        if score >= bands[name]:
            return name.capitalize()
    return "None"


def _action(total: float) -> str:
    """BLOCK, REVIEW or NORMAL by the total score (same weights and cut-offs as the pipeline)."""
    return "BLOCK" if total >= BLOCK_SCORE else "REVIEW" if total >= REVIEW_SCORE else "NORMAL"


def build_demo_frames(n: int = 4000, seed: int = 7) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    bands = {"critical": 60, "high": 50, "medium": 30, "low": 10}
    ids = [f"{x:016x}" for x in rng.integers(1 << 40, 1 << 60, size=n, dtype=np.int64)]
    pk = rng.choice(len(PACKAGES), size=n, p=[.26, .24, .12, .05, .12, .07, .07, .07])
    base_gb = rng.lognormal(0.3, 0.9, size=n)

    # rule score: most subscribers 0, a long tail up to ~70
    flagged = rng.random(n) < 0.06
    risk = np.where(flagged, rng.choice([10, 15, 25, 30, 35, 40, 50, 60, 65, 70], size=n,
                                        p=[.2, .15, .15, .12, .1, .08, .08, .06, .04, .02]), 0).astype(float)
    pct = np.clip(rng.beta(1.2, 6, size=n) + (risk / 140) * rng.random(n), 0, 1)
    # strong rule scores usually come with a strong model score, as in real data
    boost = (risk >= 50) & (rng.random(n) < 0.6)
    pct = np.where(boost, rng.uniform(0.95, 1.0, size=n), pct)
    pct = np.round(pct, 4)

    rows, hits, daily = [], [], []
    for i, sid in enumerate(ids):
        pkg, cat, seg = PACKAGES[pk[i]]
        r = risk[i]
        rule_level = 2 if r >= bands["high"] else 1 if r >= bands["medium"] else 0
        model_level = 2 if pct[i] >= 0.99 else 1 if pct[i] >= 0.95 else 0
        combined = float(np.round(RULE_WEIGHT * min(r / 100, 1) + MODEL_WEIGHT * pct[i], 4))
        action = _action(combined)
        priority = 1 if (rule_level == 2 and model_level >= 1) else 2 if rule_level + model_level >= 3 else 3
        n_rules = 0 if r == 0 else int(min(6, 1 + r // 20 + rng.integers(0, 2)))
        rules = sorted(rng.choice(["r01", "r02", "r03", "r04", "r05", "r06", "r07"],
                                  size=n_rules, replace=False).tolist()) if n_rules else []
        feat = FEATURES[int(rng.integers(0, len(FEATURES)))]
        z = float(np.round(2 + pct[i] * 6 * rng.random(), 2))
        reason = "; ".join(filter(None, [
            f"rules: {','.join(rules)}" if rules else "", f"rule_score={r:g} ({_band(r, bands)})",
            f"model_pct={pct[i]:.4f} top_feature={feat}"]))
        rows.append(dict(
            subscriber=sid, action=action, priority=priority, requires_human_approval=action == "BLOCK",
            combined_score=combined, risk_score=r, risk_band=_band(r, bands), rules_hit=rules,
            anomaly_score=float(np.round(-0.5 + pct[i] * 0.4, 4)), anomaly_pct=float(pct[i]),
            top_feature=feat, top_feature_z=z, rule_level=rule_level, model_level=model_level,
            reason=reason, primary_offer=pkg, customer_segment=seg))
        gb = base_gb[i] * (1 + r / 12)
        daily_gb = []
        for d_i, d in enumerate(DEMO_DATES):
            day_gb = float(max(0.01, gb * rng.lognormal(0, 0.35)))
            up_share = float(np.clip(rng.beta(2, 8) + (0.5 if "r04" in rules and d_i == 1 else 0), 0.01, 0.95))
            daily_gb.append(day_gb)
            daily.append(dict(subscriber=sid, usage_date=d, primary_offer=pkg, offer_category=cat,
                              customer_segment=seg, total_gb=day_gb, upload_gb=day_gb * up_share,
                              download_gb=day_gb * (1 - up_share),
                              ul_dl_ratio=up_share / (1 - up_share), supp_offer_count=int(rng.integers(0, 3 + int(r // 25)))))
        for rid in rules:
            d = DEMO_DATES[int(rng.integers(0, 3))]
            thr = float(np.round(rng.uniform(20, 80), 2))
            hits.append(dict(subscriber=sid, usage_date=d, offer_category=cat, rule_id=rid, level=None,
                             value=float(np.round(thr * rng.uniform(1.05, 3), 2)), threshold=thr))
    decisions = pd.DataFrame(rows)
    daily_df = pd.DataFrame(daily)
    feats = daily_df.groupby("subscriber").agg(
        active_days=("usage_date", "nunique"), avg_daily_total_gb=("total_gb", "mean"),
        max_daily_total_gb=("total_gb", "max"), avg_daily_upload_gb=("upload_gb", "mean"),
        avg_ul_dl_ratio=("ul_dl_ratio", "mean"), max_supp_offer_count=("supp_offer_count", "max"),
    ).reset_index()
    feats = feats.merge(decisions[["subscriber", "primary_offer"]], on="subscriber")
    hit_days = pd.DataFrame(hits).groupby("subscriber")["usage_date"].nunique().rename("flagged_days")
    feats = feats.merge(hit_days, on="subscriber", how="left").fillna({"flagged_days": 0})
    mapping = pd.DataFrame({
        "masked_id": ids,
        "msisdn": [f"947{int(x) % 100_000_000:08d}" for x in rng.integers(0, 10**8, size=n)],
    })
    # row-level usage with the supplementary offer: a base offer for everyone, an add-on for some
    clean = []
    for r in daily:
        mb = r["total_gb"] * 1024
        add_on = sum(map(ord, str(r["subscriber"]))) % 3 == 0
        parts = [("BASE", "S_" + str(r["primary_offer"]), "POP_SO_M_SLT_" + str(r["primary_offer"]).replace(" ", "_"), 0.8 if add_on else 1.0)]
        if add_on:
            parts.append(("ADDON", "S_EXTRA_GB", "POP_SO_A_SLT_Extra_GB", 0.2))
        for cat_, code_, name_, share_ in parts:
            clean.append(dict(subscriber=r["subscriber"], usage_date=r["usage_date"], offer_category=cat_, supp_offer=code_,
                              supplementary_offer_name=name_, up_flux_mb=mb * share_ * (r["upload_gb"] / r["total_gb"]),
                              down_flux_mb=mb * share_ * (r["download_gb"] / r["total_gb"])))
    return {
        "clean": pd.DataFrame(clean),
        "decisions": decisions, "features": feats, "hits": pd.DataFrame(hits),
        "daily": daily_df.drop(columns=["customer_segment"]), "mapping": mapping,
    }


def load_demo(client: DuckDbClient, settings: Settings, n: int = 4000, seed: int = 7) -> None:
    frames = build_demo_frames(n, seed)
    client.register(settings.decisions, frames["decisions"])
    client.register(settings.features, frames["features"])
    client.register(settings.hits, frames["hits"])
    client.register(settings.daily, frames["daily"])
    client.register(settings.clean, frames["clean"])
    client.register(settings.mapping, frames["mapping"])
    pkgs = sorted(frames["decisions"]["primary_offer"].dropna().unique())
    client.register(settings.offers, pd.DataFrame({
        "offer_code": pkgs, "offer_name": ["POP_PO_SLT_DEMO_" + p.replace(" ", "_") for p in pkgs]}))
