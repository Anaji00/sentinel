"""A test that may be looked at every day and still not call a bad agent early by chance (24 December 2026, "reports/Agent recommendations
pre-registration - 24 Dec.md", part 2). Pure; a verdict is a proposal to the owner and stops nothing.

An ordinary t-test looked at daily passes far more often than it says. Here a bet is placed against the agent each session: starting from 1, the stake is
multiplied by 1 - share * result, where a result is the session's mean signed excess in units of the stock's usual move, clipped to one. If the agent's calls
are worth nothing or better, that wealth cannot be expected to grow whatever the day it is looked at, so the chance it ever reaches 1 / ALPHA is at most
ALPHA (Ville's inequality). It needs no bell curve and no fixed number of sessions. It does need results that do not overlap, so only the one-session grade is used.

The same bet the other way says whether an agent is worth more than nothing. That is weaker evidence than the registered 20 or 40 session read, and is
reported as such.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Sequence

from shared.utils.agent_clusters import signed_excess
from shared.utils.call_horizons import HorizonCall

FROM = datetime(2026, 12, 28, 5, 0, tzinfo=timezone.utc)      # midnight in New York; no call made since had a result when this was written
FAMILY = 10                                                   # agent series that may be tested; the error rate is shared between them
ALPHA = 0.05 / FAMILY
SHARES = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)       # bets of several sizes, averaged, so none has to be chosen


def wealth(results: Sequence[float]) -> float:
    """The highest the averaged bet that the mean is below zero has ever stood, over results in the order they came."""
    stakes = [1.0] * len(SHARES)
    best = 1.0
    for x in results:
        clipped = min(1.0, max(-1.0, float(x)))
        stakes = [w * (1.0 - s * clipped) for w, s in zip(stakes, SHARES)]
        best = max(best, sum(stakes) / len(stakes))
    return best


def rows(calls: Iterable[HorizonCall]) -> List[Dict[str, Any]]:
    """One row per agent series, from its one-session results since FROM."""
    by: Dict[str, Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    for c in calls:
        signed = signed_excess(c.direction, c.excess_beta)
        if c.held == 1 and c.at >= FROM and signed is not None and c.usual_move:
            by[c.agent][c.entry].append(signed / c.usual_move)
    out: List[Dict[str, Any]] = []
    for agent, days in sorted(by.items()):
        results = [sum(days[d]) / len(days[d]) for d in sorted(days)]
        worse, better = wealth(results), wealth([-x for x in results])
        bar = 1.0 / ALPHA
        out.append({"agent": agent, "entry_sessions": len(results), "against": round(worse, 2), "for": round(better, 2), "needed": round(bar, 1),
                    "verdict": "stop: worse than nothing" if worse >= bar else "worth more than nothing so far" if better >= bar else "no verdict"})
    return out


__all__ = ["ALPHA", "FAMILY", "FROM", "SHARES", "rows", "wealth"]
