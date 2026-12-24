"""
shared/utils/alert_shadow_rank.py

A second opinion on which alerts to read first: how rare the match is for its stock, how many separate events support it, and how close in
time they were. Pure; recorded beside each alert by services/correlation/rarity_job.py and read by nothing that ranks, filters or sizes.

The weights were fixed before any alert was scored ("reports/Shadow ranking pre-registration - 24 Dec.md"). Changing one is a new VERSION
and a new registration. scripts/alert_shadow_rank_report.py makes the one comparison.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils import rule_rarity
from shared.utils.grades_v2 import tstat

VERSION = 1
W_RARE, W_SEPARATE, W_CLOSE = 0.5, 0.3, 0.2
SEPARATE_FULL = 4                  # separate events beyond the trigger at which that part is complete
CLOSE_WITHIN_MIN = 24 * 60.0
CLOSE_UNKNOWN = 0.5                # a bare date has no minutes: neither close nor far

MIN_ALERTS = 6                     # on one date, so that a third is at least two alerts
MIN_DATES = 20
PASS_T = 1.65
MAX_SESSIONS = 60


def score(weeks_matched: int, weeks_checked: int, evidence: Mapping[str, Any]) -> Optional[float]:
    """0 to 1, or None when the alert could not be checked against every earlier week."""
    if weeks_checked < rule_rarity.WEEKS or not isinstance(evidence, Mapping):
        return None
    rare = 1.0 - weeks_matched / weeks_checked
    separate = min(1.0, float(evidence.get("distinct_events") or 0) / SEPARATE_FULL)
    gap = evidence.get("gap_minutes")
    close = CLOSE_UNKNOWN if gap is None else 1.0 - min(1.0, abs(float(gap)) / CLOSE_WITHIN_MIN)
    return round(W_RARE * rare + W_SEPARATE * separate + W_CLOSE * close, 4)


def _top_third(alerts: List[Tuple[float, float, str, float]], by: int) -> float:
    """Mean move of the third ranked highest. Ties go by the alert's id, which says nothing about the move."""
    ranked = sorted(alerts, key=lambda a: (-a[by], a[2]))[:len(alerts) // 3]
    return sum(a[3] for a in ranked) / len(ranked)


def compare(rows: Iterable[Tuple[date, str, float, float, float]]) -> Dict[str, Any]:
    """(date, alert id, shadow score, confidence, move against the stock's usual) -> the shadow's top third minus confidence's, one number
    a date, over the first MIN_DATES dates."""
    by_date: Dict[date, List[Tuple[float, float, str, float]]] = defaultdict(list)
    for day, alert_id, shadow, confidence, move in rows:
        by_date[day].append((shadow, confidence, alert_id, move))
    usable = [alerts for _day, alerts in sorted(by_date.items()) if len(alerts) >= MIN_ALERTS]
    out: Dict[str, Any] = {"dates": len(usable), "needed": MIN_DATES, "difference": None, "t": None, "passed": None}
    if len(usable) >= MIN_DATES:
        per_day = [_top_third(a, 0) - _top_third(a, 1) for a in usable[:MIN_DATES]]
        t = tstat(per_day)
        out.update(difference=round(sum(per_day) / len(per_day), 3), t=None if t is None else round(t, 2), passed=t is not None and t >= PASS_T)
    return out


__all__ = ["MAX_SESSIONS", "MIN_ALERTS", "MIN_DATES", "PASS_T", "VERSION", "compare", "score"]
