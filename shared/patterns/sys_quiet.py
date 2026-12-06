"""Detector gone quiet: a rule family that normally fires every session fired nothing, although the kind of event that triggers it kept arriving.

Silent when the whole feed of alerts was low that session (a host or platform gap is not one detector's fault) or when the family's trigger type is
unknown. Operational only. Pure; no I/O."""
from __future__ import annotations

from datetime import date, timedelta
from statistics import median
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set
from zoneinfo import ZoneInfo

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import themes as th
from shared.utils.producer_grades import rule_family

NY = ZoneInfo("America/New_York")
SESSIONS = 20
USUAL_MIN = 5.0                  # a family must normally fire at least this often per session (median)
ARRIVING = 0.5                   # share of usual below which an input, or the platform as a whole, counts as not arriving
TYPE_SHARE = 0.2                 # a trigger type behind at least this share of the family's alerts

_FIRED_SQL = """
    SELECT rule_name, (detected_at AT TIME ZONE 'America/New_York')::date AS d, count(*) AS n FROM correlations
    WHERE detected_at > $1 AND rule_id NOT LIKE 'PATTERN\\_%' AND rule_id NOT LIKE 'THEME\\_%' GROUP BY 1, 2
"""
_ARRIVED_SQL = """
    SELECT type, (occurred_at AT TIME ZONE 'America/New_York')::date AS d, count(*) AS n FROM events WHERE occurred_at > $1 GROUP BY 1, 2
"""
_TRIGGERS_SQL = """
    SELECT c.rule_name, t.type, count(*) AS n FROM correlations c
    JOIN LATERAL (SELECT type FROM events e WHERE e.event_id = c.trigger_event_id AND e.occurred_at > c.detected_at - INTERVAL '2 days'
                  AND e.occurred_at < c.detected_at + INTERVAL '1 day' LIMIT 1) t ON TRUE
    WHERE c.detected_at > $1 AND c.rule_id NOT LIKE 'PATTERN\\_%' AND c.rule_id NOT LIKE 'THEME\\_%' GROUP BY 1, 2
"""


def _day(x: Any) -> date:
    return x if type(x) is date else date.fromisoformat(str(x)[:10])


def _by_day(rows: Sequence[Mapping[str, Any]], key: str) -> Dict[str, Dict[date, int]]:
    out: Dict[str, Dict[date, int]] = {}
    for r in rows:
        name = rule_family(str(r[key])) if key == "rule_name" else str(r[key])
        days = out.setdefault(name, {})
        d = _day(r["d"])
        days[d] = days.get(d, 0) + int(r["n"])
    return out


def _trigger_types(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Set[str]]:
    counts: Dict[str, Dict[str, int]] = {}
    for r in rows:
        c = counts.setdefault(rule_family(str(r["rule_name"])), {})
        c[str(r["type"])] = c.get(str(r["type"]), 0) + int(r["n"])
    return {f: {t for t, n in c.items() if n >= TYPE_SHARE * sum(c.values())} for f, c in counts.items()}


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if len(days) < SESSIONS + 1:
        return []
    session, before = days[-1], days[-SESSIONS - 1:-1]
    if session >= inputs.now.astimezone(NY).date():
        return []                                          # the session is not over
    fired = _by_day(rows_of(inputs, "fired"), "rule_name")
    arrived = _by_day(rows_of(inputs, "arrived"), "type")
    total = {d: sum(v.get(d, 0) for v in fired.values()) for d in [*before, session]}
    if total[session] < ARRIVING * median(total[d] for d in before):
        return []
    types = _trigger_types(rows_of(inputs, "triggers"))
    out: List[Finding] = []
    for family, counts in sorted(fired.items()):
        usual = median(counts.get(d, 0) for d in before)
        if usual < USUAL_MIN or counts.get(session, 0):
            continue
        inputs_seen = []
        for t in sorted(types.get(family, ())):
            norm = median(arrived.get(t, {}).get(d, 0) for d in before)
            now = arrived.get(t, {}).get(session, 0)
            if norm > 0 and now >= ARRIVING * norm:
                inputs_seen.append((t, now, norm))
        if not inputs_seen:
            continue                                       # its input stopped too, or is unknown: not shown to be the detector
        out.append(Finding(
            subject=family, session=session, headline=f"Detector gone quiet: \"{family}\" fired nothing on {session} (usually {usual:.0f} a session)",
            cause=[f"Its trigger events still arrived: {t} {now:,} against a usual {norm:,.0f}." for t, now, norm in inputs_seen],
            numbers={"usual": usual, "inputs": {t: now for t, now, _ in inputs_seen}},
            checks=[Check(1, "whether it is still silent the next session", {"family": family})],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    days = th.sessions_of(inputs.closes)
    later = [d for d in days if d > finding.session]
    fired = _by_day(rows_of(inputs, "fired"), "rule_name")
    if len(later) < check.sessions or not fired:
        return None
    day = later[check.sessions - 1]
    if day < inputs.now.astimezone(NY).date() - timedelta(days=_DAYS - 1):
        return Verdict(None, f"{day} is older than the window read")
    n = fired.get(finding.subject, {}).get(day, 0)
    return Verdict(n == 0, f"still silent on {day}" if n == 0 else f"fired {n} times on {day}")


_DAYS = 45
PATTERN = Pattern(
    id="sys_quiet", version=1, title="Detector gone quiet", claim="operational", daily_cap=5, detect=detect, judge=judge, needs_closes=True,
    every_minutes=720,
    queries=(Query("fired", _FIRED_SQL, _DAYS), Query("arrived", _ARRIVED_SQL, _DAYS), Query("triggers", _TRIGGERS_SQL, 14)),
)
