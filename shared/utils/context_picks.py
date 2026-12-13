"""Choosing what a scenario is shown (13 December 2026). Pure: the callers do the reading.

The prompt had been taking whatever ranked first: the loudest headlines of the week whatever their subject, three graph
links that were mostly lag tests and officers' names, and another company's bulletin when its name contained the ticker.
"""
from __future__ import annotations

import re
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

# Who a company sells to, buys from, competes with and depends on, ahead of statistics about its price and lists of people.
LINK_PRIORITY: Dict[str, int] = {
    "SUPPLIER_TO": 0, "CUSTOMER_OF": 0, "POSITIVE_EXPOSURE_TO": 1, "INVERSE_EXPOSURE_TO": 1, "COMMODITY_EXPOSURE": 1,
    "COMPETES_WITH": 2, "PEER_OF": 2, "SYMPATHY_MOVER": 3, "GRANGER_CAUSES": 4, "STATISTICALLY_CORRELATED_WITH": 4,
}
_OTHER = 5
# One kind of link cannot take every place: a company with eleven competitors still shows its suppliers and exposure.
PER_KIND = 2
# Vendors the civic feeds track, as listed companies.
VENDOR_TICKERS: Dict[str, str] = {
    "Axon": "AXON", "Motorola Solutions": "MSI", "Palantir": "PLTR", "Rekor": "REKR", "Cellebrite": "CLBT",
    "SoundThinking": "SSTI", "RELX (LexisNexis)": "RELX", "Thomson Reuters (CLEAR)": "TRI",
}
ATTENTION_RATIO = 2.0
ATTENTION_MIN_DAYS = 10


def link_rank(rel: str) -> int:
    return LINK_PRIORITY.get(str(rel), _OTHER)


def pick_links(relationships: Sequence[Mapping[str, Any]], limit: int) -> List[Mapping[str, Any]]:
    """The links to show for one subject: by kind of link, at most PER_KIND of each, the given order kept within a kind.
    Places left over are filled from what was passed over."""
    ranked = sorted(relationships, key=lambda r: link_rank(r.get("rel", "")))
    seen: Dict[str, int] = {}
    picked: List[Mapping[str, Any]] = []
    spare: List[Mapping[str, Any]] = []
    targets = set()
    for r in ranked:
        rel, target = str(r.get("rel", "")), str(r.get("connected", ""))
        if (rel, target) in targets:
            continue
        targets.add((rel, target))
        seen[rel] = seen.get(rel, 0) + 1
        (picked if seen[rel] <= PER_KIND else spare).append(r)
    return (picked + spare)[:limit]


def _whole(word: str, text: str) -> bool:
    return re.search(rf"(?<![A-Z0-9]){re.escape(word)}(?![A-Z0-9])", text) is not None


def bulletin_is_about(bulletin: Mapping[str, Any], subjects: Iterable[str]) -> bool:
    """A bulletin belongs to a subject by its ticker or id, or by the subject's whole words in its name."""
    wanted = {str(s).upper() for s in subjects if s}
    if str(bulletin.get("ticker") or "").upper() in wanted or str(bulletin.get("primary_entity_id") or "").upper() in wanted:
        return True
    name = str(bulletin.get("primary_entity_name") or "").upper()
    return any(len(s) >= 3 and _whole(s, name) for s in wanted)


def brief_is_about(brief: Mapping[str, Any], subjects: Iterable[str], tags: Iterable[str]) -> bool:
    """An intelligence brief reaches a scenario by its region or by naming a subject."""
    hotspots = {str(h).strip().lower() for h in brief.get("geographic_hotspots") or [] if h}
    if hotspots & {str(t).strip().lower() for t in tags if t}:
        return True
    named = {str(brief.get("primary_entity") or "").upper(), str(brief.get("ticker") or "").upper()}
    named |= {str(e.get("name") or "").upper() for e in brief.get("entities") or [] if isinstance(e, Mapping)}
    return bool({str(s).upper() for s in subjects if s} & (named - {""}))


def name_pattern(names: Iterable[str]) -> Optional[str]:
    """A PostgreSQL case-insensitive whole-word pattern for company or place names; None when there is nothing to match."""
    kept = sorted({n.strip() for n in names if n and len(n.strip()) >= 4}, key=len, reverse=True)[:30]
    return rf"\m({'|'.join(re.escape(n) for n in kept)})\M" if kept else None


def court_line(ticker: str, cases: Sequence[Mapping[str, Any]]) -> Optional[str]:
    if not cases:
        return None
    latest = "; ".join(f"{c['case_name']} ({str(c['date_filed'])[:10]})" for c in cases[:2])
    return f"- {ticker} court cases filed in the last 180 days: {len(cases)}. Latest: {latest}"


def lobbying_line(ticker: str, rows: Sequence[Mapping[str, Any]]) -> Optional[str]:
    """The latest reported quarter's lobbying spend and the subjects named."""
    if not rows:
        return None
    quarter = max((int(r["year"]), str(r["period"])) for r in rows)
    current = [r for r in rows if (int(r["year"]), str(r["period"])) == quarter]
    total = sum(float(r.get("amount") or 0) for r in current)
    issues = sorted({i for r in current for i in r.get("issues") or []})[:4]
    return f"- {ticker} lobbying, {quarter[0]} {quarter[1]}: ${total:,.0f} on {', '.join(issues) or 'unstated subjects'}"


def holdings_line(ticker: str, disclosures: int) -> Optional[str]:
    return f"- {ticker} stock appears on {disclosures} judges' financial disclosures" if disclosures else None


def attention_line(ticker: str, views: Sequence[Mapping[str, Any]]) -> Optional[str]:
    """Said only when the latest day's page views are well above the usual; `views` is newest first."""
    if len(views) <= ATTENTION_MIN_DAYS:
        return None
    usual = sorted(float(v["views"]) for v in views[1:31])[len(views[1:31]) // 2]
    latest = float(views[0]["views"])
    if usual <= 0 or latest < ATTENTION_RATIO * usual:
        return None
    return f"- {ticker} Wikipedia page views on {str(views[0]['day'])[:10]}: {latest / usual:.1f} times the usual day"


def event_line(row: Mapping[str, Any], today: date) -> str:
    kind = str(row["type"]).replace("_", " ")
    return f"- {str(row['primary_entity_id'])} {kind} on {str(row['occurred_at'])[:10]}: {str(row.get('headline') or '')[:120]}"


__all__ = ["VENDOR_TICKERS", "attention_line", "brief_is_about", "bulletin_is_about", "court_line", "event_line",
           "holdings_line", "link_rank", "lobbying_line", "name_pattern", "pick_links"]
