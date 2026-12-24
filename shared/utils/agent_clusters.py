"""Date-clustered grades for agent calls: one observation per (agent, horizon, entry session), t over sessions.

The stored agent_skill / agent_calls grades count every call as independent, so one regime week carried most of an agent's sample (quant_trading_engine hit 0.448,
t -3.6 on 402 calls; clustered by date, t -1.37 on 29 dates; stock_correlation_agent.baseline stored t 6.3, clustered 1.87 on 7 dates). Here each date contributes
the mean signed excess return over SPY (positive = the call was right; `agent_predictions.excess_spy`), and a row with fewer than MIN_DATES dates is "not judged",
the registered rule (A2: 20 independent days), which is different from "no skill". Additive: nothing is gated on it. Pure; no I/O.

The date is the call's entry session, not the day it was made (27 Nov 2026): calls made Friday evening, Saturday and Sunday all enter at Friday's close, and
counted as three dates they were three observations of one session. One call can also be a session's whole weight (a single NVDA call moved one mean by 387 bps),
so each row also shows the median over sessions and the mean over sessions holding at least MIN_CALLS_PER_CLUSTER calls. The verdict still uses every session.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.utils.excess_return import ALIGNED_MIN_HORIZON_HOURS
from shared.utils.grades_v2 import tstat

_NEW_YORK = ZoneInfo("America/New_York")
MIN_DATES = 20
MIN_SHOWN_DATES = 3
MIN_CALLS_PER_CLUSTER = 3
# One-sided 5% across about 8 agents (Bonferroni): the macro engine's 24-hour t of 2.03 is the best of eight tried and does not clear it.
MULTIPLE_T = 2.5

Call = Tuple[str, Optional[int], date, Optional[float]]      # (agent, horizon hours, entry session, signed excess return or None)


def entry_day(sessions: Sequence[date], call_day: date) -> date:
    """The session whose close a call's grade starts from: the last session on or before the call's date (services/agents/excess_grading.py).
    `sessions` ascending. A date before the first known session, or no sessions at all, keeps its own date."""
    i = bisect_right(sessions, call_day)
    return sessions[i - 1] if i else call_day


def graded_entry_day(sessions: Sequence[date], at: datetime, horizon_hours: Optional[int]) -> date:
    """The entry session excess_spy and excess_beta start from (services/agents/excess_grading.py). A call of a day or more made before 16:00 New York
    starts at the previous close, so Monday midday's calls and the weekend's are one observation; labelled by their own day they were two (24 Dec 2026)."""
    if int(horizon_hours or 0) < ALIGNED_MIN_HORIZON_HOURS:
        return entry_day(sessions, at.astimezone(timezone.utc).date())
    ny = at.astimezone(_NEW_YORK)
    return entry_day(sessions, ny.date() if ny.hour >= 16 else ny.date() - timedelta(days=1))


def signed_excess(direction: str, excess: Optional[float]) -> Optional[float]:
    """Positive = the call was right. Flat or unknown directions, and calls with no excess return, give None."""
    if excess is None:
        return None
    if direction == "up":
        return float(excess)
    if direction == "down":
        return -float(excess)
    return None


def verdict(t: Optional[float], mean: float, n_dates: int, lags: int = 0, t_overlap: Optional[float] = None) -> str:
    """For calls longer than a session (lags > 0) a pass also needs the overlap-allowed t at MULTIPLE_T and twice (lags + 1) sessions (registered 4 Dec
    2026, reports/Agent retool plan - 27 Nov.md, note 8). It can only make a pass harder; trailing and no-difference verdicts are as before."""
    if n_dates < max(MIN_DATES, 2 * (lags + 1) if lags else 0) or t is None:
        return "not judged: too few dates"
    if t >= MULTIPLE_T and mean > 0:
        if lags and (t_overlap is None or t_overlap < MULTIPLE_T):
            return "no difference from the market once overlapping windows are allowed for"
        return "beats the market on the date-clustered test"
    if t <= -MULTIPLE_T and mean < 0:
        return "trails the market on the date-clustered test"
    return "no difference from the market"


def overlap_lags(horizon_hours: Optional[int]) -> int:
    """How many neighbouring entry sessions share part of a call's window (services/agents/excess_grading.py: horizon // 24 sessions)."""
    return max(0, int(horizon_hours or 0) // 24 - 1)


def overlap_tstat(per_session: Sequence[float], lags: int) -> Optional[float]:
    """t of the mean with a Newey-West (Bartlett) allowance for `lags` sessions of overlap, never larger in size than the plain t. `per_session` in entry
    order. None with fewer than twice (lags + 1) sessions: too few to say how much they share."""
    n = len(per_session)
    plain = tstat(per_session)
    if plain is None or not lags:
        return plain
    if n < 2 * (lags + 1):
        return None
    mean = sum(per_session) / n
    dev = [x - mean for x in per_session]
    variance = sum(d * d for d in dev) / (n - 1)
    for k in range(1, lags + 1):
        variance += 2.0 * (1.0 - k / (lags + 1)) * sum(dev[i] * dev[i - k] for i in range(k, n)) / (n - 1)
    if variance <= 0:
        return plain
    widened = mean / (variance / n) ** 0.5
    return widened if abs(widened) < abs(plain) else plain


def grade_agents(calls: Iterable[Call]) -> List[Dict[str, Any]]:
    """One row per (agent, horizon or 'all') with at least MIN_SHOWN_DATES dates; calls with no excess return are counted per agent, not graded."""
    by: Dict[Tuple[str, Optional[int]], Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    longest: Dict[str, int] = defaultdict(int)
    skipped: Dict[str, int] = defaultdict(int)
    for agent, horizon, day, s in calls:
        if s is None:
            skipped[agent] += 1
            continue
        longest[agent] = max(longest[agent], int(horizon or 0))
        by[(agent, None)][day].append(float(s))
        by[(agent, horizon)][day].append(float(s))
    out: List[Dict[str, Any]] = []
    for (agent, h), days in by.items():
        if len(days) < MIN_SHOWN_DATES:
            continue
        per_day = [sum(v) / len(v) for v in days.values()]
        n = sum(len(v) for v in days.values())
        mean = sum(per_day) / len(per_day)
        t = tstat(per_day)
        lags = overlap_lags(longest[agent] if h is None else h)
        t_overlap = overlap_tstat([sum(days[d]) / len(days[d]) for d in sorted(days)], lags)
        top3 = sum(sorted((len(v) for v in days.values()), reverse=True)[:3]) / n
        broad = [sum(v) / len(v) for v in days.values() if len(v) >= MIN_CALLS_PER_CLUSTER]
        out.append({"agent": agent, "horizon_h": h, "calls": n, "dates": len(days), "mean_signed_bps": round(1e4 * mean, 1),
                    "median_signed_bps": round(1e4 * median(per_day), 1), "dates_with_min_calls": len(broad),
                    # Part of a pass for calls longer than a session (registered 4 Dec 2026).
                    "overlap_lags": lags, "t_overlap": None if t_overlap is None else round(t_overlap, 2),
                    "mean_signed_bps_min_calls": round(1e4 * sum(broad) / len(broad), 1) if broad else None,
                    "t_over_dates": None if t is None else round(t, 2), "top3_date_share": round(top3, 3),
                    "hit_share_by_date": round(sum(sum(1 for x in v if x > 0) / len(v) for v in days.values()) / len(days), 3),
                    "skipped_no_excess": skipped.get(agent, 0) if h is None else None, "verdict": verdict(t, mean, len(days), lags, t_overlap)})
    return sorted(out, key=lambda r: (r["agent"], r["horizon_h"] is not None, r["horizon_h"] or 0))


__all__ = ["MIN_CALLS_PER_CLUSTER", "MIN_DATES", "entry_day", "grade_agents", "graded_entry_day", "signed_excess", "verdict"]
