"""What an agent's record supports saying about its next call: a shadow of the stored confidence (registered 24 December 2026,
reports/Agent call horizons and confidence pre-registration - 24 Dec.md). Pure; no I/O; nothing reads it but its own report.

The live figure is one cap per agent, its overall hit rate. This one is the chance of being right by agent, then horizon, then what set the call off, each
level pulled towards the one above it and the first towards 50%, so a thin record says "about even" instead of a lucky 80%. One entry session counts once
however many calls it holds. Each call is given the figure known when it was made: only calls whose exit close came before that day are counted.

Changing a constant here changes a registered test: write a new registration instead.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple
from zoneinfo import ZoneInfo

from shared.utils.agent_clusters import signed_excess
from shared.utils.call_horizons import REGISTERED_FROM
from shared.utils.excess_return import sessions_held
from shared.utils.grades_v2 import tstat

_NEW_YORK = ZoneInfo("America/New_York")
PULL = (40.0, 20.0, 20.0)       # sessions' worth of the level above, for agent, agent and horizon, and agent, horizon and trigger
MIN_SESSIONS = 40
T_BAR = 2.0
MIN_LISTED = 5                  # sessions a cell needs to be listed in the current table

Cell = Tuple[str, ...]


class ConfidenceCall(NamedTuple):
    agent: str
    at: datetime                # timezone-aware
    direction: str
    horizon_hours: int
    trigger: str                # source_type, or "none"
    entry: date
    exit: date
    excess_beta: float          # unsigned, from the first close after the call, over the call's own horizon
    stated: Optional[float]     # the confidence stored with the call: today's figure


def _cells(c: ConfidenceCall) -> Tuple[Cell, Cell, Cell]:
    return (c.agent,), (c.agent, str(c.horizon_hours)), (c.agent, str(c.horizon_hours), c.trigger)


class _Record:
    """Right share by session for each cell, updated one call at a time."""

    def __init__(self) -> None:
        self._days: Dict[Cell, Dict[date, List[int]]] = defaultdict(dict)
        self._right: Dict[Cell, float] = defaultdict(float)

    def add(self, c: ConfidenceCall, right: bool) -> None:
        for cell in _cells(c):
            day = self._days[cell].setdefault(c.entry, [0, 0])
            before = day[0] / day[1] if day[1] else 0.0
            day[0] += int(right)
            day[1] += 1
            self._right[cell] += day[0] / day[1] - before

    def sessions(self, cell: Cell) -> int:
        return len(self._days.get(cell, ()))

    def chance(self, cell: Cell) -> float:
        p = 0.5
        for depth in range(1, len(cell) + 1):
            at = cell[:depth]
            pull = PULL[depth - 1]
            p = (self._right.get(at, 0.0) + pull * p) / (self.sessions(at) + pull)
        return p

    def cells(self) -> List[Cell]:
        return sorted(k for k in self._days if len(k) == len(PULL))


def _right(c: ConfidenceCall) -> Optional[bool]:
    signed = signed_excess(c.direction, c.excess_beta)
    return None if signed is None else signed > 0


def replay(calls: Iterable[ConfidenceCall]) -> Tuple[List[Tuple[ConfidenceCall, float, bool]], _Record]:
    """Each call with the figure known when it was made and whether it was right, and the record after all of them."""
    known = [(c, r) for c in calls if (r := _right(c)) is not None]
    by_exit = sorted(known, key=lambda x: (x[0].exit, x[0].at))
    record, out, i = _Record(), [], 0
    for c, right in sorted(known, key=lambda x: x[0].at):
        made = c.at.astimezone(_NEW_YORK).date()
        while i < len(by_exit) and by_exit[i][0].exit < made:
            record.add(*by_exit[i])
            i += 1
        out.append((c, record.chance(_cells(c)[-1]), right))
    for item in by_exit[i:]:
        record.add(*item)
    return out, record


def _compare(rows: List[Tuple[ConfidenceCall, float, bool]]) -> Dict[str, Any]:
    by: Dict[date, List[Tuple[float, float, float]]] = defaultdict(list)
    for c, shadow, right in rows:
        y = 1.0 if right else 0.0
        by[c.entry].append(((shadow - y) ** 2, (float(c.stated or 0.0) - y) ** 2, (0.5 - y) ** 2))
    days = [[sum(v[k] for v in by[d]) / len(by[d]) for k in range(3)] for d in sorted(by)]
    n = len(days)
    out: Dict[str, Any] = {name: round(sum(d[k] for d in days) / n, 4) for k, name in enumerate(("brier_shadow", "brier_today", "brier_even"))}
    for k, name in ((1, "today"), (2, "even")):
        t = tstat([d[k] - d[0] for d in days])
        out[f"t_better_than_{name}"] = None if t is None else round(t, 2)
    return out


def confidence_report(calls: Iterable[ConfidenceCall]) -> Dict[str, Any]:
    """The current table, and the shadow figure against today's and against a flat 50%. The registered sample gives only counts below MIN_SESSIONS entry
    sessions; its first MIN_SESSIONS are then judged once. Lower Brier is better."""
    rows, record = replay(calls)
    # A call with no stored confidence has nothing to be compared with, and calls held for several sessions share their results with their neighbours.
    rows = [r for r in rows if r[0].stated is not None and sessions_held(r[0].horizon_hours) == 1]
    out: Dict[str, Any] = {"now": [
        {"agent": cell[0], "horizon_h": int(cell[1]), "trigger": cell[2], "entry_sessions": record.sessions(cell), "chance_right": round(record.chance(cell), 3)}
        for cell in record.cells() if record.sessions(cell) >= MIN_LISTED]}
    for name in ("earlier", "registered"):
        mine = [r for r in rows if (r[0].at >= REGISTERED_FROM) == (name == "registered")]
        if name == "registered":
            kept = set(sorted({r[0].entry for r in mine})[:MIN_SESSIONS])
            mine = [r for r in mine if r[0].entry in kept]
        sessions = len({r[0].entry for r in mine})
        block: Dict[str, Any] = {"calls": len(mine), "entry_sessions": sessions, "verdict": "exploratory, not judged" if name == "earlier" else "not judged yet"}
        if sessions >= (MIN_SESSIONS if name == "registered" else MIN_LISTED):
            block.update(_compare(mine))
            if name == "registered":
                both = [block["t_better_than_today"], block["t_better_than_even"]]
                block["verdict"] = "better than today's figure and than 50%" if all(t is not None and t >= T_BAR for t in both) else "not better"
        out[name] = block
    return out


__all__ = ["ConfidenceCall", "MIN_SESSIONS", "PULL", "T_BAR", "confidence_report", "replay"]
