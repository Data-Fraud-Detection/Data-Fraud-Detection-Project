"""Isolation Forest anomaly model on subscriber behaviour features.

Pure pandas / scikit-learn so it can be tested without Spark. The Spark glue lives in
pipeline.py (run_train, run_score).
"""

from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from .config import Config

MAD_TO_STD = 1.4826


def feature_columns(cfg: Config) -> tuple[list[str], list[str]]:
    m = cfg["model"]
    return list(m["features_log"]), list(m["features_plain"])


def build_matrix(pdf: pd.DataFrame, log_cols: list[str], plain_cols: list[str]) -> pd.DataFrame:
    """Numeric matrix: log1p on heavy-tailed columns, nulls filled with 0 (a null here means
    'undefined', e.g. no ratio because download was zero, or a single active day)."""
    x = pdf[log_cols + plain_cols].astype("float64").copy()
    x[log_cols] = np.log1p(x[log_cols].clip(lower=0))
    return x.replace([np.inf, -np.inf], np.nan).fillna(0.0)


def fit(pdf: pd.DataFrame, cfg: Config) -> dict:
    m = cfg["model"]
    if len(pdf) < m["min_train_rows"]:
        raise ValueError(f"need at least {m['min_train_rows']} rows to train, got {len(pdf)}")
    log_cols, plain_cols = feature_columns(cfg)
    x = build_matrix(pdf, log_cols, plain_cols)
    model = IsolationForest(
        n_estimators=m["n_estimators"],
        max_samples=min(m["max_samples"], len(x)),
        contamination=m["contamination"],
        random_state=m["random_state"],
        n_jobs=-1,
    ).fit(x)
    center = x.median()
    scale = ((x - center).abs().median() * MAD_TO_STD).replace(0, np.nan).fillna(1.0)
    return {
        "model": model,
        "log_cols": log_cols,
        "plain_cols": plain_cols,
        "center": center,
        "scale": scale,
        "trained_rows": int(len(x)),
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def score(pdf: pd.DataFrame, bundle: dict) -> pd.DataFrame:
    """Anomaly score (higher = more unusual), its percentile, and the most deviating feature.

    The reason column is a robust z-score (median / MAD), not a SHAP value: it names the
    feature on which the subscriber is furthest from typical behaviour."""
    x = build_matrix(pdf, bundle["log_cols"], bundle["plain_cols"])
    raw = -bundle["model"].score_samples(x)
    z = ((x - bundle["center"]) / bundle["scale"]).reset_index(drop=True)
    top = z.abs().idxmax(axis=1)
    out = pd.DataFrame(
        {
            "subscriber": pdf["subscriber"].to_numpy(),
            "anomaly_score": raw,
            "anomaly_pct": pd.Series(raw).rank(pct=True).to_numpy(),
            "top_feature": top.to_numpy(),
            "top_feature_z": [float(z.at[i, c]) for i, c in top.items()],
        }
    )
    out["model_trained_at"] = bundle["trained_at"]
    return out
