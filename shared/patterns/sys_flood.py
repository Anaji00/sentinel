"""One family floods the feed: more than 30% of a week's alerts come from one rule family.

Says who it is about and how much is repetition, and comes back five sessions later. Reported when it starts, and on Fridays while it lasts. It changes
no tier and no cap (the owner's decision). Pure; no I/O."""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import themes as th
from shared.utils.producer_grades import rule_family

NY = ZoneInfo("America/New_York")
SHARE = 0.30
MIN_ALERTS = 200                 # below this a share says little
LATER = 5
_DAYS = 30

_ALERTS_SQL = """
    SELECT rule_name, (detected_at AT TIME ZONE 'America/New_York')::date AS d, primary_entity_id AS t, count(*) AS n FROM correlations
    WHERE detected_at > $1 AND alert_tier >= 2 AND rule_id NOT LIKE 'PATTERN\\_%' AND rule_id <> 'THEME_FOLLOWUP' GROUP BY 1, 2, 3
"""


def _day(x: Any) -> date:
    return x if type(x) is date else date.fromisoformat(str(x)[:10])


def _week(rows: Sequence[Mapping[str, Any]], end: date) -> Tuple[int, Dict[str, Dict[str, int]]]:
    """(alerts in the seven days to `end`, family -> subject -> alerts)."""
    families: Dict[str, Dict[str, int]] = {}
    total = 0
    for r in rows:
        if not end - timedelta(days=7) < _day(r["d"]) <= end:
            continue
        subjects = families.setdefault(rule_family(str(r["rule_name"])), {})
        subjects[str(r["t"])] = subjects.get(str(r["t"]), 0) + int(r["n"])
        total += int(r["n"])
    return total, families


def _share(families: Mapping[str, Mapping[str, int]], total: int, family: str) -> float:
    return sum(families.get(family, {}).values()) / total if total else 0.0


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if not days:
        return []
    session, rows = days[-1], rows_of(inputs, "alerts")
    total, families = _week(rows, session)
    if total < MIN_ALERTS:
        return []
    old_total, old = _week(rows, session - timedelta(days=7))
    out: List[Finding] = []
    for family, subjects in sorted(families.items()):
        n = sum(subjects.values())
        if n / total <= SHARE:
            continue
        started = old_total >= MIN_ALERTS and _share(old, old_total, family) <= SHARE
        if not started and session.weekday() != 4:
            continue
        top = sorted(subjects.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
        repeats = 1 - len(subjects) / n
        out.append(Finding(
            subject=family, session=session,
            headline=f"One family floods the feed: \"{family}\" is {n / total:.0%} of {total:,} alerts in the week to {session}",
            cause=[f"{len(subjects):,} subjects; {repeats:.0%} of its alerts repeat a subject already named that week.",
                   "Most named: " + ", ".join(f"{s} ({c})" for s, c in top) + "."],
            numbers={"alerts": n, "of": total, "share": round(n / total, 3), "subjects": len(subjects)},
            checks=[Check(LATER, f"whether it is still above {SHARE:.0%} of the week's alerts", {"family": family})],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    later = [d for d in th.sessions_of(inputs.closes) if d > finding.session]
    if len(later) < check.sessions:
        return None
    end = later[check.sessions - 1]
    if end - timedelta(days=7) < inputs.now.astimezone(NY).date() - timedelta(days=_DAYS):
        return Verdict(None, f"the week to {end} is older than the window read")
    total, families = _week(rows_of(inputs, "alerts"), end)
    if total < MIN_ALERTS:
        return Verdict(None, f"only {total} alerts in the week to {end}")
    share = _share(families, total, finding.subject)
    return Verdict(share > SHARE, f"{share:.0%} of {total:,} alerts in the week to {end}")


PATTERN = Pattern(
    id="sys_flood", version=1, title="One family floods the feed", claim="operational", daily_cap=3, detect=detect, judge=judge, needs_closes=True,
    every_minutes=720, queries=(Query("alerts", _ALERTS_SQL, _DAYS),),
)
