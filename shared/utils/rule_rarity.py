"""
shared/utils/rule_rarity.py

Whether an alert is unusual for its stock: in how many of the last four weeks would the same rule, asked at the same weekday and hour, have
matched the same trigger? Pure; the reads are in services/correlation/rarity_job.py.

It is about the rule matching, never about the price. The one comparison with prices is registered in
"reports/Rule rarity pre-registration - 24 Dec.md" and run by scripts/rule_rarity_report.py.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils import rule_placebo
from shared.utils.grades_v2 import tstat

WEEKS = 4
# The five layers went live on 24 Dec 2026 and changed how many headlines, options trades and blocks are stored. Against the weeks before, a
# stock looks unusual only because less was kept, so no earlier window may start before this. Move it when a feed's volume changes again.
SERIES_START = datetime(2026, 12, 25, tzinfo=timezone.utc)
# An earlier week counts only if the feeds were up for at least this share of the hours they were up for now.
MIN_COVERAGE = 0.5

RARE_AT_MOST, ROUTINE_AT_LEAST = 0, 3          # of the WEEKS
MIN_DATES = 20
PASS_T = 1.65
MAX_SESSIONS = 60


def earlier_shifts(rule: Mapping[str, Any]) -> List[int]:
    """Days back for each earlier look: whole weeks, and never overlapping the rule's own window."""
    return [rule_placebo.shift_days(rule) * k for k in range(1, WEEKS + 1)]


def covered(live_hours: int, earlier_hours: int) -> bool:
    return live_hours > 0 and earlier_hours >= MIN_COVERAGE * live_hours


def result(matched: Sequence[Optional[bool]]) -> Dict[str, int]:
    """One entry per earlier week, None where it could not be judged."""
    judged = [m for m in matched if m is not None]
    return {"weeks_matched": sum(judged), "weeks_checked": len(judged)}


def group(weeks_matched: int, weeks_checked: int) -> Optional[str]:
    if weeks_checked < WEEKS:
        return None
    if weeks_matched <= RARE_AT_MOST:
        return "rare"
    return "routine" if weeks_matched >= ROUTINE_AT_LEAST else None


def compare(rows: Iterable[Tuple[str, date, str, float]]) -> Dict[str, Any]:
    """(rule family, date, group, move against the stock's usual) -> rare minus routine. Only a family that raised both on one date counts, so
    neither a loud day nor a strong rule can pass for rarity; each date is one observation."""
    cells: Dict[Tuple[str, date], Dict[str, List[float]]] = defaultdict(lambda: defaultdict(list))
    for family, day, name, move in rows:
        cells[(family, day)][name].append(move)
    by_date: Dict[date, List[float]] = defaultdict(list)
    for (_family, day), sides in cells.items():
        if sides.get("rare") and sides.get("routine"):
            by_date[day].append(sum(sides["rare"]) / len(sides["rare"]) - sum(sides["routine"]) / len(sides["routine"]))
    per_day = [sum(v) / len(v) for _d, v in sorted(by_date.items())][:MIN_DATES]        # the first MIN_DATES dates, read once
    out: Dict[str, Any] = {"dates": len(by_date), "needed": MIN_DATES, "difference": None, "t": None, "passed": None}
    if len(per_day) == MIN_DATES:
        t = tstat(per_day)
        out.update(difference=round(sum(per_day) / len(per_day), 3), t=None if t is None else round(t, 2), passed=t is not None and t >= PASS_T)
    return out


__all__ = ["MAX_SESSIONS", "MIN_DATES", "PASS_T", "SERIES_START", "WEEKS", "compare", "covered", "earlier_shifts", "group", "result"]
