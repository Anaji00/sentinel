"""A headline reports a strike or fire at an oil terminal NASA's heat detections are collected for: come back and say whether the satellite saw heat.

Heat above the area's usual agrees with the report. No heat never refutes it: cloud hides fires and a hit need not burn.
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from statistics import fmean
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils.alt_episodes import as_day

TERMINALS: Dict[str, str] = {
    "Kharg Island": r"kharg", "Ras Tanura": r"ras tanura", "Fujairah Anchorage": r"fujairah", "Novorossiysk": r"novorossi[iy]sk",
    "Primorsk": r"primorsk", "Laconian Gulf": r"laconian", "Ras Isa": r"ras isa",
}
STRUCK = re.compile(r"\b(strikes?|struck|hit|hits|attack(s|ed)?|drones?|missiles?|explosions?|blasts?|fire|ablaze|burning|bomb(s|ed|ing)?)\b", re.I)
REPORT_DAYS = 3
HEAT_WINDOW_DAYS = 3
BASE_DAYS, MIN_BASE_DAYS = 56, 40
MIN_DETECTIONS, TIMES = 3, 3.0

HEADLINES_SQL = """
    SELECT event_id::text AS id, headline, occurred_at FROM events
    WHERE type = 'headline' AND occurred_at > $1 AND headline ~* '(kharg|ras tanura|fujairah|novorossi|primorsk|laconian|ras isa)'
    ORDER BY occurred_at DESC LIMIT 500
"""
HEAT_SQL = "SELECT area, day, detections FROM firms_area_daily WHERE day >= ($1::timestamptz)::date"


def reports(rows: Sequence[Mapping[str, Any]], since: date) -> Dict[str, List[Tuple[date, str, str]]]:
    """terminal -> (day, event id, headline), oldest first, for headlines that name it and speak of damage."""
    out: Dict[str, List[Tuple[date, str, str]]] = {}
    for r in sorted(rows, key=lambda r: str(r["occurred_at"])):
        headline, day = str(r.get("headline") or ""), as_day(r["occurred_at"])
        if day < since or not STRUCK.search(headline):
            continue
        for terminal, pattern in TERMINALS.items():
            if re.search(pattern, headline, re.I):
                out.setdefault(terminal, []).append((day, str(r["id"]), headline))
    return out


def detect(inputs: Inputs) -> List[Finding]:
    out: List[Finding] = []
    today = inputs.now.date()
    for terminal, said in reports(rows_of(inputs, "headlines"), today - timedelta(days=REPORT_DAYS)).items():
        first, latest = said[0][0], said[-1][0]
        out.append(Finding(
            subject=terminal, session=latest - timedelta(days=latest.weekday()),
            headline=f"{terminal}: damage reported; satellite heat to be checked",
            cause=[f"Reported {first:%d %b}: {' | '.join(h for _, _, h in said[-3:])}",
                   "A report is not a confirmation. NASA FIRMS heat detections for this area are read daily."],
            numbers={"reported": first.isoformat(), "reports": len(said)}, evidence_ids=[i for _, i, _ in said[-10:]],
            checks=[Check(5, f"were heat detections around the report above the area's usual (at least {MIN_DETECTIONS} and {TIMES:.0f} times it)?")],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    daily = {as_day(r["day"]): int(r["detections"]) for r in rows_of(inputs, "heat") if r["area"] == finding.subject}
    reported = as_day(finding.numbers["reported"])
    start, end = reported - timedelta(days=1), reported + timedelta(days=HEAT_WINDOW_DAYS - 1)
    if not daily or max(daily) < end:
        return None
    around = [daily[d] for d in daily if start <= d <= end]
    base = [v for d, v in daily.items() if start - timedelta(days=BASE_DAYS) <= d < start]
    if not around:
        return Verdict(None, "cannot tell: no satellite reading for the days of the report")
    if len(base) < MIN_BASE_DAYS:
        return Verdict(None, f"cannot tell: {max(around)} detections at most, but only {len(base)} earlier days to say what is usual "
                             f"(needs {MIN_BASE_DAYS})")
    usual, peak = fmean(base), max(around)
    if peak >= MIN_DETECTIONS and peak >= TIMES * usual:
        return Verdict(True, f"heat agrees: {peak} detections in a day against a usual {usual:.1f}")
    return Verdict(None, f"cannot tell: at most {peak} detections against a usual {usual:.1f}; cloud can hide a fire, so this refutes nothing")


PATTERN = Pattern(
    id="alt_terminal_heat", version=1, title="Reported terminal damage against satellite heat", claim="operational", daily_cap=3,
    detect=detect, judge=judge, queries=(Query("headlines", HEADLINES_SQL, 7), Query("heat", HEAT_SQL, 90)), every_minutes=360,
)
