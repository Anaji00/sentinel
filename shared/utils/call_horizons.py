"""How long an agent's call is right for: the same call followed for 1, 3, 5, 10 and 20 sessions (registered 24 December 2026,
reports/Agent call horizons and confidence pre-registration - 24 Dec.md). Pure but for reading the release switch; nothing acts on it.

Every horizon enters at the first close at or after the call, so nothing before the call is counted. A result is the stock's return less beta times SPY's,
divided by the stock's own usual move over that many sessions, so a quiet stock and a wild one weigh the same.

Changing a constant here changes a registered test: write a new registration instead.
"""
from __future__ import annotations

import math
import os
from collections import defaultdict
from datetime import date, datetime, timezone
from statistics import stdev
from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from shared.utils.agent_clusters import overlap_tstat, signed_excess
from shared.utils.preregistered_reads import AGENT_CALLS_SINCE, AGENT_FIRST_LOOK, AGENT_HORIZON_H

HORIZONS = (1, 3, 5, 10, 20)
USUAL_SESSIONS, MIN_USUAL = 60, 20       # the past daily moves a stock's usual move is measured on, and the fewest that will do
REGISTERED_FROM = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
# Entry sessions a horizon needs before its registered figure is shown at all, and the t it must then reach. One-sided 5% over about 8 agents times 5
# horizons is 1 in 800. Calls held 20 sessions share most of their window with their neighbours, and on chance prices a t of 3 came up 5% of the time, so
# each bar is the 1 in 800 point of that same t over 400,000 chance samples of the same length (24 Dec 2026).
REQUIRED: Dict[int, Tuple[int, float]] = {1: (40, 3.3), 3: (60, 4.3), 5: (60, 4.9), 10: (100, 5.3), 20: (120, 6.8)}
MIN_SHOWN = 5                            # entry sessions before an earlier, exploratory figure is shown
RELEASE_ENV = "AGENT_DECEMBER_READ_DONE"


def december_read_done() -> bool:
    """True once the owner says the late-December read's first look has been run (AGENT_DECEMBER_READ_DONE=1, or "all")."""
    return os.getenv(RELEASE_ENV, "").strip().lower() in ("1", "all")


def released(agent: str) -> bool:
    """Whether an agent's calls in the late-December sample may be shown: "1" frees the agents read in the first look, "all" every agent."""
    return december_read_done() and (os.getenv(RELEASE_ENV, "").strip().lower() == "all" or agent in AGENT_FIRST_LOOK)


def held_back(at: datetime, horizon_hours: Optional[int], agent: str) -> bool:
    """True for a call the late-December read is, or may still be, judged on, until that agent's read is done: no figure may include it before then."""
    return at >= AGENT_CALLS_SINCE and int(horizon_hours or 0) == AGENT_HORIZON_H and not released(agent)


def usual_move(stock: Mapping[date, float], spy: Mapping[date, float], beta: float, before: date) -> Optional[float]:
    """The standard deviation of the stock's daily return less beta times SPY's, over its last USUAL_SESSIONS sessions strictly before `before`."""
    days = sorted(d for d in stock if d < before and d in spy)[-(USUAL_SESSIONS + 1):]
    moves = [stock[b] / stock[a] - 1.0 - beta * (spy[b] / spy[a] - 1.0) for a, b in zip(days, days[1:])]
    if len(moves) < MIN_USUAL:
        return None
    sd = stdev(moves)
    return sd if sd > 0 and math.isfinite(sd) else None


class HorizonCall(NamedTuple):
    agent: str
    at: datetime                    # timezone-aware
    direction: str
    entry: date
    held: int
    excess_beta: float              # unsigned
    usual_move: Optional[float]     # one session's


def _figures(calls: Sequence[Tuple[date, float, float]], held: int) -> Dict[str, Any]:
    by: Dict[date, List[Tuple[float, float]]] = defaultdict(list)
    for entry, raw, scaled in calls:
        by[entry].append((raw, scaled))
    order = sorted(by)
    raw = [sum(x for x, _ in by[d]) / len(by[d]) for d in order]
    scaled = [sum(x for _, x in by[d]) / len(by[d]) for d in order]
    t = overlap_tstat(scaled, held - 1)
    return {"mean_bps": round(1e4 * sum(raw) / len(raw), 1), "mean_usual_moves": round(sum(scaled) / len(scaled), 3),
            "right_share": round(sum(sum(1 for x, _ in by[d] if x > 0) / len(by[d]) for d in order) / len(order), 3),
            "t": None if t is None else round(t, 2)}


def verdict(held: int, sessions: int, figures: Optional[Mapping[str, Any]]) -> str:
    needed, bar = REQUIRED[held]
    if sessions < needed or not figures or figures["t"] is None:
        return "not judged yet"
    if figures["mean_usual_moves"] > 0 and figures["t"] >= bar:
        return "right at this horizon"
    if figures["mean_usual_moves"] < 0 and figures["t"] <= -bar:
        return "wrong at this horizon"
    return "no difference from the market"


def horizon_rows(calls: Iterable[HorizonCall]) -> List[Dict[str, Any]]:
    """One row per agent, sample and horizon. "registered" holds calls made from REGISTERED_FROM: only its counts are given until the horizon
    has the sessions REQUIRED asks for, and those first sessions are then judged once. "earlier" is exploratory and never judged."""
    by: Dict[Tuple[str, str, int], List[Tuple[date, float, float]]] = defaultdict(list)
    for c in calls:
        signed = signed_excess(c.direction, c.excess_beta)
        if signed is None or not c.usual_move:
            continue
        sample = "registered" if c.at >= REGISTERED_FROM else "earlier"
        by[(c.agent, sample, c.held)].append((c.entry, signed, signed / (c.usual_move * math.sqrt(c.held))))
    out: List[Dict[str, Any]] = []
    for (agent, sample, held), rows in sorted(by.items()):
        registered, needed = sample == "registered", REQUIRED[held][0]
        if registered:
            kept = set(sorted({r[0] for r in rows})[:needed])
            rows = [r for r in rows if r[0] in kept]
        sessions = len({r[0] for r in rows})
        shown = sessions >= (needed if registered else MIN_SHOWN)
        figures = _figures(rows, held) if shown else None
        out.append({"agent": agent, "sample": sample, "sessions_held": held, "calls": len(rows), "entry_sessions": sessions, **(figures or {}),
                    **({"entry_sessions_needed": needed} if registered else {}),
                    "verdict": verdict(held, sessions, figures) if registered else "exploratory, not judged"})
    return out


__all__ = ["HORIZONS", "HorizonCall", "REGISTERED_FROM", "RELEASE_ENV", "REQUIRED", "december_read_done", "held_back", "horizon_rows", "released",
           "usual_move", "verdict"]
