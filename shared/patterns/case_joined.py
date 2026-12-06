"""Alerts about one stock from several different detectors, read as one case with its order, instead of as separate alerts.

924 of 2,039 alert subjects repeated in the 14 days to 5 December 2026, and each alert was written on its own. A case opens when five different kinds
of alert name one stock within five days (version 2, 5 Dec 2026: three kinds opened 116 cases a day against a cap of 10; five opens 17). Afterwards it is checked for size only: did the stock move more than its own usual.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import pattern_followup as pf
from shared.utils.producer_grades import rule_family

NY = ZoneInfo("America/New_York")
WINDOW_DAYS, KINDS, SHOWN = 5, 5, 8

_SQL = """
    SELECT correlation_id::text AS id, rule_name, primary_entity_id AS t, detected_at AS at, summary_headline AS headline FROM correlations
    WHERE detected_at > $1 AND alert_tier >= 2 AND primary_entity_id ~ '^[A-Z]{1,5}([.][A-Z])?$' AND rule_id NOT LIKE 'PATTERN\\_%'
    ORDER BY detected_at LIMIT 8000
"""


def _when(x: Any) -> datetime:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def detect(inputs: Inputs) -> List[Finding]:
    by: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows_of(inputs, "alerts"):
        at = _when(r["at"])
        if at >= inputs.now - timedelta(days=WINDOW_DAYS):
            by.setdefault(r["t"], []).append({**r, "at": at, "family": rule_family(r["rule_name"])})
    out: List[Finding] = []
    for stock, alerts in sorted(by.items()):
        alerts.sort(key=lambda a: a["at"])
        firsts: Dict[str, Dict[str, Any]] = {}
        for a in alerts:
            firsts.setdefault(a["family"], a)
        if len(firsts) < KINDS:
            continue
        order = sorted(firsts.values(), key=lambda a: a["at"])
        opened = order[KINDS - 1]["at"].astimezone(NY).date()          # the day the fifth kind arrived: stable while the window holds it
        steps = [f"{a['at'].astimezone(NY):%d %b %H:%M} New York, {a['family']}: {str(a.get('headline') or '')[:110]}" for a in order[:SHOWN]]
        out.append(Finding(
            subject=stock, session=opened, stocks=[stock],
            headline=f"{stock}: {len(firsts)} different kinds of alert within {WINDOW_DAYS} days",
            cause=["In the order they arrived (an order, not a proof that one led to the next):", *steps],
            numbers={"kinds": len(firsts), "alerts": len(alerts)}, evidence_ids=[a["id"] for a in order[:SHOWN]],
            checks=[Check(h, "whether the stock moved against the S&P 500 by more than its own usual") for h in pf.HORIZONS],
        ))
    return sorted(out, key=lambda f: -f.numbers["kinds"])


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = pf.size_after(finding.subject, finding.session, check.sessions, inputs.closes)
    if got is None:
        return None
    return Verdict(got["larger"], f"{got['relative']:+.1%} against the S&P 500 to {got['to']}, {got['ratio']:.1f} times its usual move")


PATTERN = Pattern(id="case_joined", version=2, title="Several kinds of alert on one stock", claim="size", daily_cap=10, detect=detect, judge=judge,
                  queries=(Query("alerts", _SQL, WINDOW_DAYS),), needs_closes=True, every_minutes=120)
