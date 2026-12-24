"""When a company's results came out, from the SEC filing that carries them. Pure; services/agents/collection_checks_job.py stores the answer.

Finnhub gives a result a date and a session ("amc"), and the platform learns of it at its next hourly poll. The company files the same release as an
8-K under item 2.02, and the SEC stamps the moment it accepted it. A release can reach a newswire a little before its filing, so the filing time is the
latest the result can have come out.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
RESULTS_ITEM = "2.02"
DAYS_BEFORE, DAYS_AFTER = 1, 1      # Finnhub's date can be a day off either way
OPEN_MIN, CLOSE_MIN = 9 * 60 + 30, 16 * 60


def session_of(at: datetime) -> str:
    """Finnhub's words for the time of day in New York: before the open, during, after the close."""
    ny = at.astimezone(NY)
    minute = ny.hour * 60 + ny.minute
    return "bmo" if minute < OPEN_MIN else "amc" if minute >= CLOSE_MIN else "dmh"


def _on_day(filed: datetime, report_date: date) -> bool:
    day = filed.astimezone(NY).date()
    return report_date - timedelta(days=DAYS_BEFORE) <= day <= report_date + timedelta(days=DAYS_AFTER)


def match(result: Mapping[str, Any], filings: Iterable[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """The first results filing of the same company around the report date. An amended filing (8-K/A) repeats an earlier one and is left out."""
    near = [f for f in filings if f.get("filed_at") and f["form"] == "8-K" and _on_day(f["filed_at"], result["report_date"])]
    if not near:
        return None
    first = min(near, key=lambda f: (abs((f["filed_at"].astimezone(NY).date() - result["report_date"]).days), f["filed_at"]))
    return {"accession": first["accession"], "released_at": first["filed_at"], "session": session_of(first["filed_at"])}


def rows(results: Iterable[Mapping[str, Any]], filings: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """One row a result, matched or not. `minutes_to_platform` runs from the filing to the moment the platform stored the result."""
    by: Dict[str, List[Mapping[str, Any]]] = {}
    for f in filings:
        by.setdefault(str(f["ticker"]).replace("-", "."), []).append(f)
    out = []
    for r in results:
        found = match(r, by.get(str(r["ticker"]).replace("-", "."), ())) or {}
        released, seen = found.get("released_at"), r["seen_at"]
        seen = seen if seen.tzinfo else seen.replace(tzinfo=timezone.utc)
        out.append({"ticker": r["ticker"], "report_date": r["report_date"], "seen_at": seen, "accession": found.get("accession"), "released_at": released,
                    "session": found.get("session"), "vendor_session": r.get("vendor_session") or None,
                    "minutes_to_platform": round((seen - released).total_seconds() / 60, 1) if released else None})
    return out


__all__ = ["RESULTS_ITEM", "match", "rows", "session_of"]
