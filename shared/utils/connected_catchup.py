"""The fixed rules of the connected-company catch-up test registered on 5 December 2026, before any session in its sample had happened:
reports/Connected company catch-up pre-registration - 5 Dec.md. Pure; no I/O.

Changing a constant here changes a registered test: write a new registration instead.
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.grades_v2 import tstat

BENCH = "SPY"
FIRST_SESSION = date(2026, 12, 7)
SESSIONS = 60
USUAL_SESSIONS, MIN_HISTORY = 252, 120
SOURCE_Z, SOURCE_REL = 2.0, 0.04        # the company that moved
QUIET_Z = 1.0                           # a connected company that has not
HORIZONS = (1, 5)                       # 1 is the test; 5 is reported only
MIN_CONTROL = 50
T_BAR = 2.0

Bars = Mapping[str, Mapping[date, Tuple[float, float]]]             # ticker -> day -> (open, close)


def neighbours(rows: Iterable[Mapping[str, str]]) -> Dict[str, Set[str]]:
    """{ticker: connected tickers} from the frozen file's rows {source, a, b}; a link counts both ways."""
    out: Dict[str, Set[str]] = defaultdict(set)
    for r in rows:
        a, b = r["a"], r["b"]
        if a != b:
            out[a].add(b)
            out[b].add(a)
    return dict(out)


def _relative(bars: Bars, days: Sequence[date], t: str, i: int) -> Optional[float]:
    """Close-to-close return of `t` into session i, minus the benchmark's."""
    s, m = bars.get(t, {}), bars.get(BENCH, {})
    a, b = days[i - 1], days[i]
    if a not in s or b not in s or a not in m or b not in m:
        return None
    return (s[b][1] / s[a][1] - 1.0) - (m[b][1] / m[a][1] - 1.0)


def _usual(bars: Bars, days: Sequence[date], t: str, i: int) -> Optional[float]:
    past = [r for j in range(max(1, i - USUAL_SESSIONS), i) for r in [_relative(bars, days, t, j)] if r is not None]
    if len(past) < MIN_HISTORY:
        return None
    v = math.sqrt(sum(x * x for x in past) / len(past))
    return v if v > 0 else None


def _after(bars: Bars, days: Sequence[date], t: str, i: int, horizon: int) -> Optional[float]:
    """From the next session's open to the close `horizon` sessions after i, minus the benchmark's over the same."""
    if i + horizon >= len(days):
        return None
    s, m = bars.get(t, {}), bars.get(BENCH, {})
    entry, leave = days[i + 1], days[i + horizon]
    if entry not in s or leave not in s or entry not in m or leave not in m:
        return None
    return (s[leave][1] / s[entry][0] - 1.0) - (m[leave][1] / m[entry][0] - 1.0)


def session_units(bars: Bars, days: Sequence[date], links: Mapping[str, Set[str]], i: int, horizon: int) -> List[Tuple[str, float]]:
    """(connected company, excess) for session i. A company linked to movers in both directions is left out. Excess: its signed move afterwards,
    minus the average of the same signed figure over quiet companies linked to none of that session's movers."""
    gaps: Dict[str, Tuple[float, float]] = {}
    for t in bars:
        if t == BENCH:
            continue
        rel, usual = _relative(bars, days, t, i), _usual(bars, days, t, i)
        if rel is not None and usual is not None:
            gaps[t] = (rel, rel / usual)
    movers = {t: (1.0 if rel > 0 else -1.0) for t, (rel, z) in gaps.items() if abs(z) >= SOURCE_Z and abs(rel) >= SOURCE_REL}
    if not movers:
        return []
    signs: Dict[str, Set[float]] = defaultdict(set)
    for source, sign in movers.items():
        for other in links.get(source, ()):
            if other in gaps and abs(gaps[other][1]) < QUIET_Z:
                signs[other].add(sign)
    tied = {o for s in movers for o in links.get(s, ())}
    control = [a for t, (_, z) in gaps.items() if abs(z) < QUIET_Z and t not in tied and t not in movers
               for a in [_after(bars, days, t, i, horizon)] if a is not None]
    if len(control) < MIN_CONTROL:
        return []
    usual_after = sum(control) / len(control)
    out = []
    for t, s in signs.items():
        a = _after(bars, days, t, i, horizon) if len(s) == 1 else None
        if a is not None:
            sign = next(iter(s))
            out.append((t, sign * (a - usual_after)))
    return out


def verdict(daily: Sequence[Tuple[date, float, int]]) -> Dict[str, Any]:
    """`daily`: (session, mean excess over that session's units, units), one-session horizon. Nothing but counts until SESSIONS are in."""
    full = sorted(d for d in daily if d[0] >= FIRST_SESSION and d[2] > 0)[:SESSIONS]
    out: Dict[str, Any] = {"sessions": len(full), "needed": SESSIONS, "units": sum(d[2] for d in full)}
    if len(full) < SESSIONS:
        return {**out, "verdict": "not judged: sample not full"}
    values = [d[1] for d in full]
    mean, t = sum(values) / len(values), tstat(values)
    halves = [sum(values[:SESSIONS // 2]) / (SESSIONS // 2), sum(values[SESSIONS // 2:]) / (SESSIONS - SESSIONS // 2)]
    passed = t is not None and mean > 0 and t >= T_BAR and all(h > 0 for h in halves)
    return {**out, "mean_excess": round(mean, 5), "t_over_sessions": None if t is None else round(t, 2),
            "half_means": [round(h, 5) for h in halves], "verdict": "catch-up supported" if passed else "catch-up not supported"}


__all__ = ["FIRST_SESSION", "HORIZONS", "SESSIONS", "neighbours", "session_units", "verdict"]
