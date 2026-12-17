"""Plain-language headlines computed from the same queries the charts use."""

from __future__ import annotations

from ..data.repository import Filters
from ..domain import RULE_LABELS
from .state import AppState


def findings(state: AppState, f: Filters, kpis: dict) -> list[str]:
    total = kpis["subscribers"]
    if not total:
        return []
    out: list[str] = []
    if kpis["block"]:
        out.append(f"{kpis['block']:,} subscribers are BLOCK recommendations and wait for human approval.")
    act = kpis["block"] + kpis["review"]
    out.append(f"{act:,} subscribers ({100 * act / total:.2f}%) need analyst attention (BLOCK or REVIEW).")
    pk = state.offers.rename(state.q("breakdown", "primary_offer", f), "grp")
    pk = pk[pk["subscribers"] >= state.settings.min_group_size]
    if not pk.empty:
        top = pk.assign(rate=pk["flagged"] / pk["subscribers"]).sort_values("rate", ascending=False).iloc[0]
        out.append(f"Highest BLOCK or REVIEW rate: {top['grp']} at {100 * top['rate']:.1f}% of its {int(top['subscribers']):,} subscribers.")
    rules = state.q("rule_summary", f)
    if not rules.empty:
        top = rules.sort_values("subscribers", ascending=False).iloc[0]
        out.append(f"Most common rule: {RULE_LABELS.get(top['rule_id'], top['rule_id'])} ({int(top['subscribers']):,} subscribers).")
    return out
