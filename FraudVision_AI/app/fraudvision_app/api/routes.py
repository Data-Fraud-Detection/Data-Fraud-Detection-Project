"""HTTP endpoints. Thin: check access, parse input, call the repository / service, shape the JSON."""

from __future__ import annotations

import dataclasses
import io
import logging
from datetime import date, datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, Callable

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from .. import __version__
from ..data.analytics import SORT_COLUMNS, SubscriberQuery
from ..data.repository import Filters, check_id
from ..domain import ACTIONS, BANDS, GROUP_COLUMNS, RULE_INFO, RULE_LABELS
from ..services.access import PAGES, AccessError, Principal
from ..services.activity import ACTIONS as ACTIVITY_ACTIONS
from ..services.demask import DemaskError
from ..services.offers import pretty
from .evidence import build_evidence, package_rows, peer_rows
from .insights import findings
from .serialize import jsonable, records
from .state import AppState

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api")


# --------------------------------------------------------------------------- dependencies
def get_state(request: Request) -> AppState:
    return request.app.state.fv


State = Annotated[AppState, Depends(get_state)]


def get_email(request: Request, state: State) -> str:
    """Signed-in email. Databricks Apps puts it in a header set by its own proxy."""
    h = request.headers
    email = h.get("x-forwarded-email") or h.get("x-forwarded-preferred-username")
    if email:
        return email.strip().lower()
    return state.settings.demo_user.lower() if state.settings.data_source == "demo" else ""


Email = Annotated[str, Depends(get_email)]


def client_ip(request: Request) -> str:
    fwd = request.headers.get("x-forwarded-for", "")
    return (fwd.split(",")[0].strip() if fwd else (request.client.host if request.client else ""))[:64]


def get_principal(state: State, email: Email) -> Principal:
    return state.access.resolve(email)


Who = Annotated[Principal, Depends(get_principal)]


def require(page: str) -> Callable[..., Principal]:
    """Dependency: the user must be approved for `page`."""
    def check(request: Request, state: State, who: Who) -> Principal:
        if not who.can(page):
            state.activity.record(who.email, "access_denied", page, client_ip(request))
            if who.status == "pending":
                raise HTTPException(403, "Your access request is waiting for approval.")
            raise HTTPException(403, "You do not have access to this page.")
        return who
    return check


MAX_DAYS = 90   # the dashboard shows at most the latest three months of data


def _earliest(fresh: dict) -> date | None:
    """The first day that may be shown, or None while the data is no longer than MAX_DAYS."""
    first, last = fresh.get("first_date"), fresh.get("last_date")
    if first and last and (last - first).days >= MAX_DAYS:
        return last - timedelta(days=MAX_DAYS - 1)
    return None


def recent_freshness(fresh: dict) -> dict:
    """The freshness block with the days older than MAX_DAYS left out, so the date pickers cannot go further back."""
    start = _earliest(fresh)
    if start is None:
        return fresh
    dates = [d for d in fresh["dates"] if d >= start.isoformat()]
    return {**fresh, "first_date": start, "dates": dates, "days": len(dates)}


def get_filters(
    state: State,
    segments: Annotated[list[str] | None, Query(max_length=50)] = None,
    packages: Annotated[list[str] | None, Query(max_length=50)] = None,
    actions: Annotated[list[str] | None, Query(max_length=4)] = None,
    date_from: date | None = None,
    date_to: date | None = None,
) -> Filters:
    bad = [a for a in actions or [] if a not in ACTIONS]
    if bad:
        raise HTTPException(400, f"unknown decision(s): {bad}")
    start = _earliest(state.q("freshness"))
    if start is not None and (date_from is None or date_from < start):
        date_from = start   # nothing older than the latest three months is shown
    return Filters(tuple(segments or ()), state.offers.codes(packages or ()), tuple(actions or ()), date_from, date_to)


Flt = Annotated[Filters, Depends(get_filters)]


def _since(period: str) -> datetime:
    days = {"today": 0, "7d": 6, "30d": 29, "90d": 89}.get(period)
    if days is None:
        raise HTTPException(400, "period must be today, 7d, 30d or 90d")
    start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    return start - timedelta(days=days)


# --------------------------------------------------------------------------- meta and activity
def _options(state: AppState) -> dict:
    o = state.q("filter_options")
    return {"segments": o["segments"], "packages": sorted(state.offers.name(c) for c in o["packages"])}


@router.get("/health")
def health() -> dict:
    return {"status": "ok"}


@router.get("/meta")
def meta(request: Request, state: State, who: Who) -> dict:
    s = state.settings
    out = {
        "version": __version__, "data_source": s.data_source, "min_group_size": s.min_group_size,
        "rule_labels": RULE_LABELS,
        "user": {"email": who.email, "role": who.role, "status": who.status, "pages": list(who.pages),
                 "enforced": who.enforced},
    }
    if who.status == "approved":  # pending or blocked users get no data, not even the filter lists
        out.update({
            "freshness": recent_freshness(state.q("freshness")), "options": _options(state),
            "demask": {"enabled": s.demask_enabled, "allowed": state.demask.is_allowed(who.email),
                       "daily_limit": s.demask_daily_limit, "batch_limit": s.demask_batch_limit},
        })
    elif who.status == "pending":
        state.activity.record(who.email, "access_request", "", client_ip(request))
    return jsonable(out)


class PageEvent(BaseModel):
    page: str = Field(max_length=20)


@router.post("/activity/page")
def page_event(body: PageEvent, request: Request, state: State, who: Who) -> dict:
    if body.page not in PAGES:
        raise HTTPException(400, "unknown page")
    if who.can(body.page):
        state.activity.record(who.email, "page_open", body.page, client_ip(request))
    return {"status": "ok"}


@router.post("/refresh")
def refresh(request: Request, state: State, who: Annotated[Principal, Depends(require("executive"))]) -> dict:
    state.cache.clear()
    state.activity.record(who.email, "cache_clear", "", client_ip(request))
    return {"status": "cleared"}


# --------------------------------------------------------------------------- executive
def _decision_cards(state: AppState, f: Flt, k: dict) -> dict:
    """Numbers that help decide where to look first among the high-risk subscribers."""
    counts = state.q("high_risk_counts", f).iloc[0]
    traffic = state.q("traffic_by_action", f).set_index("action")
    gb = lambda a: float(traffic["total_gb"].get(a, 0.0))          # noqa: E731
    subs = lambda a: float(traffic["subscribers"].get(a, 0.0))     # noqa: E731
    total_gb = float(traffic["total_gb"].sum())
    high_gb = gb("BLOCK") + gb("REVIEW")
    block_avg = gb("BLOCK") / subs("BLOCK") if subs("BLOCK") else None
    normal_avg = gb("NORMAL") / subs("NORMAL") if subs("NORMAL") else None
    top = state.offers.rename(state.q("package_risk", f, state.settings.min_group_size, 1), "package")
    package = None
    if not top.empty:
        r = top.iloc[0]
        package = {"name": r["package"], "subscribers": int(r["subscribers"]), "high_risk": int(r["high_risk"]),
                   "pct": 100 * float(r["high_risk"]) / float(r["subscribers"])}
    return {
        "priority1": int(counts["priority1"]), "critical": int(counts["critical"]),
        "block_pct": 100 * k["block"] / k["subscribers"] if k["subscribers"] else 0.0,
        "high_gb": high_gb, "total_gb": total_gb, "traffic_pct": 100 * high_gb / total_gb if total_gb else 0.0,
        "block_multiple": block_avg / normal_avg if block_avg and normal_avg else None,
        "top_package": package,
    }


def _typed(df: pd.DataFrame) -> pd.DataFrame:
    """Mark each row as a base package or an add-on (shown in the hover), so both kinds can sit in one chart."""
    if df.empty:
        return df
    kind = df["offer_category"].map(lambda c: "Add-on" if c == "ADDON" else "Base package")
    name = df["package"].where(df["raw_name"].isna(), df["raw_name"].map(lambda x: pretty(x) if isinstance(x, str) else x))
    return df.assign(package=name, package_type=kind).drop(columns=["offer_category", "raw_name"])


def _total_score_bands(state: AppState, f: Flt) -> list[dict]:
    """Ten rows (0-10 ... 90-100), each with the subscriber count per decision."""
    df = state.q("total_score_bands", f)
    counts = {(int(r.band), r.action): int(r.subscribers) for r in df.itertuples()}
    rows = []
    for b in range(10):
        part = df[df["band"] == b]
        row = {"range": f"{b * 10}-{b * 10 + 10}", **{a: counts.get((b, a), 0) for a in ACTIONS}}
        row["total"] = sum(row[a] for a in ACTIONS)
        n_pct = float(part["pct_n"].sum())
        # averages over the whole band, so the total score can be read from the two parts
        row["avg_rule_score"] = float(part["rule_sum"].sum()) / row["total"] if row["total"] else None
        row["avg_model_pct"] = float(part["pct_sum"].sum()) / n_pct if n_pct else None
        rows.append(row)
    return rows


def _avg_gb_by_day(df: pd.DataFrame) -> list[dict]:
    """One row per day with the average GB per subscriber for high, medium and low risk."""
    rows = []
    for day, g in df.groupby("usage_date"):
        g = g.set_index("action")
        row = {"usage_date": day}
        for key, action in (("high", "BLOCK"), ("medium", "REVIEW"), ("low", "NORMAL")):
            subs = float(g["subscribers"].get(action, 0.0))
            row[key] = float(g["total_gb"].get(action, 0.0)) / subs if subs else 0.0
        rows.append(row)
    return rows


def prefetch(state: AppState, calls: list[tuple]) -> None:
    """Run independent warehouse queries side by side (the client has a small connection pool). Their results land in the
    cache, so the code that follows reads them instantly instead of waiting for each query in turn."""
    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        list(pool.map(lambda c: state.q(*c), calls))


@router.get("/overview")
def overview(state: State, f: Flt, _: Annotated[Principal, Depends(require("executive"))]) -> dict:
    prefetch(state, [(n, f) for n in ("kpis", "usage_kpis", "action_counts", "rule_summary", "hits_by_date", "usage_by_day", "risk_by_day",
                                       "avg_gb_by_day", "high_risk_counts", "traffic_by_action")]
             + [("breakdown", "primary_offer", f), ("package_risk", f, state.settings.min_group_size, 1)])
    k = state.q("kpis", f)
    usage = state.q("usage_kpis", f)
    actions = state.q("action_counts", f).set_index("action").reindex(ACTIONS).fillna(0).reset_index()
    rules = state.q("rule_summary", f)
    rules = rules.assign(label=rules["rule_id"].map(RULE_LABELS).fillna(rules["rule_id"]))
    hits = state.q("hits_by_date", f)
    hits = hits.assign(label=hits["rule_id"].map(RULE_LABELS).fillna(hits["rule_id"]))
    return jsonable({
        "kpis": k, "usage": usage, "findings": findings(state, f, k), "cards": _decision_cards(state, f, k),
        "actions": records(actions), "rules": records(rules),
        "hits_by_day": records(hits),
        "usage_by_day": records(state.q("usage_by_day", f)),
        "risk_by_day": records(state.q("risk_by_day", f)),
        "avg_gb_by_day": jsonable(_avg_gb_by_day(state.q("avg_gb_by_day", f))),
    })


@router.get("/usage-top")
def usage_top(state: State, f: Flt, _: Annotated[Principal, Depends(require("executive"))],
              group: Annotated[str, Query(pattern="^(ALL|BLOCK|HIGH)$")] = "ALL") -> dict:
    """Each day's top 5 packages, for all subscribers, BLOCK only, or BLOCK and REVIEW."""
    df = state.q("usage_by_day_package", f, 5, group)
    readable = df["raw_name"].map(lambda x: pretty(x) if isinstance(x, str) and x else None)
    df = df.assign(package=readable.fillna(df["package"])).drop(columns=["raw_name"])
    return jsonable({"rows": records(df)})


# --------------------------------------------------------------------------- subscribers
@router.get("/breakdown")
def breakdown(state: State, f: Flt, _: Annotated[Principal, Depends(require("subscribers"))],
              by: str = "primary_offer") -> dict:
    if by not in GROUP_COLUMNS:
        raise HTTPException(400, f"by must be one of {list(GROUP_COLUMNS)}")
    df = state.q("breakdown", by, f)
    if by == "primary_offer":
        df = state.offers.rename(df, "grp")
    min_n = state.settings.min_group_size
    df = df.assign(flag_rate=(100 * df["flagged"] / df["subscribers"]).where(df["subscribers"] >= min_n))
    df = df.sort_values(["flagged", "subscribers"], ascending=False)
    return {"label": GROUP_COLUMNS[by], "min_group_size": min_n, "rows": records(df)}


@router.get("/queue")
def queue(state: State, f: Flt, _: Annotated[Principal, Depends(require("subscribers"))],
          limit: Annotated[int, Query(ge=1, le=5000)] = 200) -> dict:
    return {"rows": records(state.offers.rename(state.q("priority_list", f, limit), "primary_offer"))}


def _squery(search: str, min_score: float | None, max_score: float | None, sort: str, desc: bool) -> SubscriberQuery:
    try:
        return SubscriberQuery(search, min_score, max_score, sort, desc)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/subscribers")
def subscriber_list(
    request: Request, state: State, f: Flt, who: Annotated[Principal, Depends(require("subscribers"))],
    search: Annotated[str, Query(max_length=64)] = "",
    min_score: Annotated[float | None, Query(ge=0, le=200)] = None,
    max_score: Annotated[float | None, Query(ge=0, le=200)] = None,
    sort: str = "risk_score", desc: bool = True,
    page: Annotated[int, Query(ge=0, le=100_000)] = 0, size: Annotated[int, Query(ge=1, le=200)] = 25,
) -> dict:
    q = _squery(search, min_score, max_score, sort, desc)
    if q.search:
        state.activity.record(who.email, "search", q.search, client_ip(request))
    df, total = state.repo.subscriber_page(f, q, page, size)  # not cached: search terms rarely repeat
    return {"rows": records(state.offers.rename(df, "primary_offer")), "total": total, "page": page, "size": size, "sorts": list(SORT_COLUMNS)}


def _csv_safe(df: pd.DataFrame) -> pd.DataFrame:
    """Spreadsheet apps run cells starting with = + - @ as formulas, so those are neutralised."""
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = out[col].map(lambda v: "'" + v if isinstance(v, str) and v[:1] in ("=", "+", "-", "@") else v)
    return out


@router.get("/subscribers/export")
def subscriber_export(
    request: Request, state: State, f: Flt, who: Annotated[Principal, Depends(require("subscribers"))],
    format: Annotated[str, Query(pattern="^(csv|parquet)$")] = "csv",
    search: Annotated[str, Query(max_length=64)] = "",
    min_score: Annotated[float | None, Query(ge=0, le=200)] = None,
    max_score: Annotated[float | None, Query(ge=0, le=200)] = None,
    sort: str = "risk_score", desc: bool = True,
) -> Response:
    q = _squery(search, min_score, max_score, sort, desc)
    limit = state.settings.export_row_limit
    df = state.repo.subscriber_export(f, q, limit + 1)
    truncated = len(df) > limit
    df = df.head(limit)
    df = state.offers.rename(df, "primary_offer").rename(columns={"primary_offer": "package"})
    df["rules_hit"] = df["rules_hit"].map(lambda r: ",".join(r) if r is not None and len(r) else "")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    state.activity.record(who.email, f"export_{format}", f"{len(df)} rows", client_ip(request))
    headers = {"X-Export-Truncated": "true" if truncated else "false", "Cache-Control": "no-store"}
    if format == "csv":
        body, mime = _csv_safe(df).to_csv(index=False).encode("utf-8"), "text/csv"
    else:
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        body, mime = buf.getvalue(), "application/octet-stream"
    headers["Content-Disposition"] = f'attachment; filename="fraud_subscribers_{stamp}.{format}"'
    return Response(body, media_type=mime, headers=headers)


@router.get("/subscribers/search")
def search(request: Request, state: State, who: Annotated[Principal, Depends(require("subscribers"))],
           q: Annotated[str, Query(min_length=3, max_length=64)]) -> dict:
    state.activity.record(who.email, "search", q, client_ip(request))
    return {"rows": records(state.offers.rename(state.q("search_subscribers", q), "primary_offer"))}


@router.get("/subscribers/{subscriber_id}")
def subscriber(request: Request, state: State, who: Annotated[Principal, Depends(require("subscribers"))],
               subscriber_id: str) -> dict:
    sid = check_id(subscriber_id)
    # the queries do not depend on each other, so run them side by side (the client has a small connection pool)
    names = ["subscriber_profile", "subscriber_daily", "subscriber_hits", "peer_comparison",
             "subscriber_package_summary", "subscriber_package_days", "subscriber_supplementary"]
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        got = dict(zip(names, pool.map(lambda n: state.q(n, sid), names)))
    start = _earliest(state.q("freshness"))
    if start is not None:   # the day-by-day tables show only the latest three months
        for n in ("subscriber_daily", "subscriber_hits", "subscriber_package_days", "subscriber_supplementary"):
            df = got[n]
            if not df.empty and "usage_date" in df.columns:
                got[n] = df[pd.to_datetime(df["usage_date"]).dt.date >= start]
    profile = state.offers.rename(got["subscriber_profile"], "primary_offer")
    if profile.empty:
        raise HTTPException(404, "Subscriber not found")
    state.activity.record(who.email, "open_subscriber", sid, client_ip(request))
    daily = state.offers.rename(got["subscriber_daily"], "primary_offer")
    agg = daily.groupby("usage_date", as_index=False)[["upload_gb", "download_gb"]].sum() if not daily.empty else daily
    raw_hits = got["subscriber_hits"]
    hits = raw_hits.assign(rule=raw_hits["rule_id"].map(RULE_LABELS).fillna(raw_hits["rule_id"]))
    prof = records(profile)[0]
    peers = peer_rows(got["peer_comparison"])
    return jsonable({"profile": prof, "daily": records(agg), "hits": records(hits),
                     "evidence": build_evidence(prof, raw_hits, peers),
                     "package_analytics": {
                         "summary": package_rows(state.offers.rename(got["subscriber_package_summary"], "primary_offer")),
                         "days": records(state.offers.rename(got["subscriber_package_days"], "primary_offer")),
                     },
                     "supplementary": _supplementary(got["subscriber_supplementary"]),
                     **_usage_summary(daily)})


def _supplementary(df):
    """Add-ons and supplementary offers: one summary row per offer, plus the day-by-day rows."""
    if df.empty:
        return {"summary": [], "days": []}
    df = df.assign(name=df["raw_name"].map(lambda n: pretty(n) if isinstance(n, str) and n else None))
    df["name"] = df["name"].fillna(df["code"])
    summary = df.groupby(["code", "name", "offer_category"], as_index=False).agg(
        total_gb=("total_gb", "sum"), upload_gb=("upload_gb", "sum"), download_gb=("download_gb", "sum"),
        active_days=("usage_date", "nunique"), peak_gb=("total_gb", "max"))
    grand = float(summary["total_gb"].sum())
    summary["share_pct"] = 100 * summary["total_gb"] / grand if grand else 0.0
    summary = summary.sort_values("total_gb", ascending=False)
    return {"summary": records(summary), "days": records(df[["usage_date", "name", "offer_category", "total_gb", "upload_gb", "download_gb"]])}


def _usage_summary(daily):
    """Total usage, usage per package, and daily usage per package for one subscriber."""
    if daily.empty:
        return {"totals": None, "by_package": [], "daily_by_package": []}
    # one row per package name, even when the same package has usage under more than one type
    day_pkg = daily.groupby(["usage_date", "primary_offer"], as_index=False)[["total_gb", "upload_gb", "download_gb"]].sum()
    types = daily.groupby("primary_offer")["offer_category"].agg(lambda c: " + ".join(sorted({str(x) for x in c.dropna()})) or None)
    by_pkg = day_pkg.groupby("primary_offer", as_index=False).agg(
        total_gb=("total_gb", "sum"), upload_gb=("upload_gb", "sum"), download_gb=("download_gb", "sum"),
        active_days=("usage_date", "nunique"), max_daily_gb=("total_gb", "max"))
    by_pkg["offer_category"] = by_pkg["primary_offer"].map(types)
    grand = float(by_pkg["total_gb"].sum())
    by_pkg["avg_daily_gb"] = by_pkg["total_gb"] / by_pkg["active_days"]
    by_pkg["share_pct"] = 100 * by_pkg["total_gb"] / grand if grand else 0.0
    by_pkg = by_pkg.sort_values("total_gb", ascending=False)
    per_day = day_pkg.groupby("usage_date")["total_gb"].sum()
    totals = {
        "total_gb": grand, "upload_gb": float(by_pkg["upload_gb"].sum()), "download_gb": float(by_pkg["download_gb"].sum()),
        "active_days": int(per_day.shape[0]), "avg_daily_gb": float(per_day.mean()), "max_daily_gb": float(per_day.max()),
        "packages": int(by_pkg.shape[0]),
    }
    return {"totals": totals, "by_package": records(by_pkg),
            "daily_by_package": records(day_pkg[["usage_date", "primary_offer", "total_gb"]])}


# --------------------------------------------------------------------------- risk
@router.get("/risk")
def risk(state: State, f: Flt, _: Annotated[Principal, Depends(require("risk"))]) -> dict:
    dist = state.q("score_distribution", f)
    dist = dist.assign(range=dist["score_from"].map(lambda s: f"{int(s)}-{int(s) + 9}" if s < 90 else "90+"))
    shown = [b for b in BANDS if b != "None"]
    bands = state.q("band_counts", f).set_index("risk_band").reindex(shown).fillna(0).reset_index()
    k = state.q("kpis", f)
    total = k["subscribers"] or 1
    stats = state.q("rule_summary", f).set_index("rule_id")
    rule_rows = [{
        "rule_id": r, "label": RULE_LABELS[r], **RULE_INFO[r],
        "triggers": int(stats["hits"].get(r, 0)), "subscribers": int(stats["subscribers"].get(r, 0)),
        "trigger_rate": 100 * float(stats["subscribers"].get(r, 0)) / total,
    } for r in RULE_LABELS]
    blocked = state.q("blocked_by_package", f, 15)
    n_blocked = int(k["block"] + k["review"]) or 1
    blocked = blocked.assign(share_pct=100 * blocked["blocked"] / n_blocked)
    return jsonable({
        "kpis": k, "rules": rule_rows,
        "score_distribution": records(dist), "bands": records(bands),
        "matrix": records(state.q("decision_matrix", f)),
        "total_score_bands": _total_score_bands(state, f),
        "decision_summary": records(state.q("decision_summary", f).set_index("action").reindex(ACTIONS).dropna(subset=["subscribers"]).reset_index()),
        "top_features": records(state.q("top_features", f)),
        "rules_per_subscriber": records(state.q("rules_per_subscriber", f)),
        "package_risk": records(state.offers.rename(state.q("package_risk", f, state.settings.min_group_size, 100), "package")),
        "blocked_packages": records(_typed(state.offers.rename(blocked, "package"))),
        "top_packages": records(_typed(state.offers.rename(state.q("top_packages", f, 15), "package"))),
        "min_group_size": state.settings.min_group_size,
        "patterns": _patterns(state, f),
    })


def _patterns(state: AppState, f: Filters) -> dict:
    """Fraud patterns: traffic exposure, rules that fire together, and repeat behaviour."""
    traffic = state.q("traffic_by_action", f).set_index("action").reindex(ACTIONS).fillna(0).reset_index()
    all_gb = float(traffic["total_gb"].sum()) or 1.0
    traffic = traffic.assign(share_pct=100 * traffic["total_gb"] / all_gb,
                             avg_gb=traffic["total_gb"] / traffic["subscribers"].where(traffic["subscribers"] > 0))
    combos = state.q("rule_combinations", f, 10)
    combos = combos.assign(combo=combos["rules"].map(
        lambda rs: " + ".join(r.upper().replace("R0", "R") for r in rs) if len(rs) else "Model only (no rule)"))
    days = state.q("flagged_days", f)
    high_days = state.q("flagged_days", dataclasses.replace(f, actions=("BLOCK",)))  # High risk subscribers only
    return {"traffic": records(traffic), "combos": records(combos[["combo", "subscribers"]]),
            "flagged_days": records(days), "flagged_days_high": records(high_days)}


# --------------------------------------------------------------------------- demasking
class RevealRequest(BaseModel):
    subscriber: str = Field(min_length=3, max_length=64)
    ticket: str = Field(max_length=32)
    reason: str = Field(max_length=500)


class BatchRequest(BaseModel):
    subscribers: list[str] = Field(min_length=1, max_length=5000)
    ticket: str = Field(max_length=32)
    reason: str = Field(max_length=500)


Demasker = Annotated[Principal, Depends(require("demask"))]


@router.get("/demask/status")
def demask_status(state: State, who: Demasker) -> dict:
    s, svc = state.settings, state.demask
    out = {"enabled": s.demask_enabled, "allowed": svc.is_allowed(who.email), "admin": svc.is_admin(who.email),
           "daily_limit": s.demask_daily_limit, "batch_limit": s.demask_batch_limit, "remaining": None, "ready": False}
    if out["allowed"]:
        try:
            state.repo.ensure_audit_table()
            out["remaining"] = svc.remaining_today(who.email)
            out["ready"] = state.repo.mapping_available()
        except Exception:  # noqa: BLE001
            log.exception("demask status check failed")
    return out


@router.post("/demask/reveal")
def demask_reveal(body: RevealRequest, request: Request, state: State, who: Demasker) -> dict:
    try:
        res = state.demask.reveal(who.email, body.subscriber, body.reason, body.ticket)
    except DemaskError as exc:
        raise HTTPException(400, str(exc)) from exc
    state.activity.record(who.email, "demask", res.subscriber, client_ip(request))
    return {"subscriber": res.subscriber, "msisdn": res.msisdn, "remaining_today": res.remaining_today}


@router.post("/demask/batch")
def demask_batch(body: BatchRequest, request: Request, state: State, who: Demasker) -> dict:
    try:
        res = state.demask.reveal_batch(who.email, body.subscribers, body.reason, body.ticket)
    except DemaskError as exc:
        raise HTTPException(400, str(exc)) from exc
    state.activity.record(who.email, "demask_batch", f"{res.revealed} of {len(res.rows)} ids", client_ip(request))
    return {"rows": res.rows, "revealed": res.revealed, "not_found": res.not_found,
            "remaining_today": res.remaining_today}


@router.get("/demask/audit")
def demask_audit(state: State, who: Demasker) -> dict:
    if not state.demask.is_allowed(who.email):
        raise HTTPException(403, "Not authorised")
    admin = state.demask.is_admin(who.email)
    return {"rows": records(state.repo.recent_audit(None if admin else who.email)),
            "scope": "all users" if admin else "you"}


# --------------------------------------------------------------------------- admin
class AccessChange(BaseModel):
    email: str = Field(max_length=320)
    role: str = Field(max_length=20)
    status: str = Field(max_length=20)
    pages: list[str] = Field(default_factory=list, max_length=len(PAGES))


@router.get("/admin/users")
def admin_users(state: State, _: Annotated[Principal, Depends(require("users"))]) -> dict:
    return jsonable({"rows": state.access.users(), "pages": list(PAGES)})


@router.put("/admin/users")
def admin_set_user(body: AccessChange, request: Request, state: State,
                   who: Annotated[Principal, Depends(require("users"))]) -> dict:
    try:
        state.access.set_access(who, body.email, body.role, body.status, body.pages)
    except AccessError as exc:
        raise HTTPException(400, str(exc)) from exc
    state.activity.record(who.email, "access_change", f"{body.email.strip().lower()} -> {body.role}/{body.status}",
                          client_ip(request))
    return {"status": "saved"}


@router.delete("/admin/users")
def admin_remove_user(email: Annotated[str, Query(max_length=320)], request: Request, state: State,
                      who: Annotated[Principal, Depends(require("users"))]) -> dict:
    try:
        state.access.remove(who, email)
    except AccessError as exc:
        raise HTTPException(400, str(exc)) from exc
    state.activity.record(who.email, "access_change", f"{email.strip().lower()} removed", client_ip(request))
    return {"status": "removed"}


@router.get("/admin/activity")
def admin_activity(
    state: State, _: Annotated[Principal, Depends(require("activity"))],
    period: str = "7d", user: Annotated[str, Query(max_length=320)] = "", action: Annotated[str, Query(max_length=30)] = "",
    page: Annotated[int, Query(ge=0, le=100_000)] = 0, size: Annotated[int, Query(ge=1, le=200)] = 25,
) -> dict:
    if action and action not in ACTIVITY_ACTIONS:
        raise HTTPException(400, "unknown action")
    since = _since(period)
    state.activity.flush()  # show events that are still in the write queue
    rows, total = state.repo.activity_log(since, user.strip().lower() or None, action or None, size, page * size)
    return jsonable({
        "totals": state.repo.activity_totals(since), "by_day": records(state.repo.activity_by_day(since)),
        "pages": records(state.repo.activity_pages(since)), "people": records(state.repo.activity_people(since)),
        "log": records(rows), "total": total, "actions": ACTIVITY_ACTIONS,
    })
