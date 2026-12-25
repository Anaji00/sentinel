"""The fixed rules of two reads registered on 4 December 2026 before their samples existed or were complete:
reports/Peer alert tier pre-registration - 4 Dec.md and reports/Agent read pre-registration - late December.md. Pure; no I/O.

Changing a constant here changes a registered test: write a new registration instead.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.utils.agent_clusters import MULTIPLE_T, signed_excess
from shared.utils.grades_v2 import tstat

# ── Peer alert tier ─────────────────────────────────────────────────────────
PEER_RULE_PREFIX = "Quantitative Equity Peer"
PEER_FIRST_SESSION = date(2026, 12, 7)
PEER_SESSIONS = 20
PEER_MIN_PER_GROUP = 5          # a session with fewer units in either group is skipped, not counted
PEER_T_BAR = 2.0

# ── Late-December agent read ────────────────────────────────────────────────
AGENT_CALLS_SINCE = datetime(2026, 11, 26, 15, 51, tzinfo=timezone.utc)      # the claim-key and deadline-pricing fixes went live
AGENT_READ_NOT_BEFORE = date(2026, 12, 28)
AGENT_SESSIONS = 20
AGENT_HORIZON_H = 24
# Read together in one look; every other agent is read alone (reports/Agent read timing pre-registration - 25 Dec.md). From AGENT_FIRST_LOOK_UNTIL a member
# still short of its sessions no longer holds the others back.
AGENT_FIRST_LOOK = ("macro_intelligence_engine", "stock_correlation_agent.baseline", "stock_correlation_agent.evidence", "stock_correlation_agent.sympathy")
AGENT_FIRST_LOOK_UNTIL = date(2027, 1, 16)


def peer_group(metrics: Optional[Mapping[str, Any]]) -> Optional[str]:
    """"A" (two or more peers and a positive backtest Sharpe), "B" (measured, but not both), or None when either figure is missing."""
    try:
        peers = int((metrics or {})["peer_count"])
        sharpe = float((metrics or {})["sharpe_ratio"])
    except (KeyError, TypeError, ValueError):
        return None
    if sharpe != sharpe:
        return None
    return "A" if peers >= 2 and sharpe > 0 else "B"


def peer_verdict(units: Iterable[Tuple[date, str, float]]) -> Dict[str, Any]:
    """`units`: (entry session, group, move ratio), already one per ticker and session. The sample is the first PEER_SESSIONS qualifying sessions from
    PEER_FIRST_SESSION; later ones are ignored. No difference or t is returned until the sample is full."""
    by: Dict[date, Dict[str, List[float]]] = defaultdict(lambda: {"A": [], "B": []})
    for day, group, ratio in units:
        if day >= PEER_FIRST_SESSION:
            by[day][group].append(float(ratio))
    full = sorted(d for d, g in by.items() if len(g["A"]) >= PEER_MIN_PER_GROUP and len(g["B"]) >= PEER_MIN_PER_GROUP)[:PEER_SESSIONS]
    out: Dict[str, Any] = {"sessions": len(full), "needed": PEER_SESSIONS, "units_a": sum(len(by[d]["A"]) for d in full),
                           "units_b": sum(len(by[d]["B"]) for d in full)}
    if len(full) < PEER_SESSIONS:
        return {**out, "verdict": "not judged: sample not full"}
    a = [sum(by[d]["A"]) / len(by[d]["A"]) for d in full]
    b = [sum(by[d]["B"]) / len(by[d]["B"]) for d in full]
    diff = [x - y for x, y in zip(a, b)]
    mean, t = sum(diff) / len(diff), tstat(diff)
    passed = t is not None and mean > 0 and t >= PEER_T_BAR
    return {**out, "first": full[0].isoformat(), "last": full[-1].isoformat(), "mean_ratio_a": round(sum(a) / len(a), 3),
            "mean_ratio_b": round(sum(b) / len(b), 3), "mean_difference": round(mean, 3), "t_over_sessions": None if t is None else round(t, 2),
            "verdict": "tier supported" if passed else "tier not supported"}


def agent_read(calls: Sequence[Tuple[str, date, str, Optional[float]]], today: date) -> List[Dict[str, Any]]:
    """`calls`: (agent, entry session, direction, unsigned excess_beta) for 24-hour calls made since AGENT_CALLS_SINCE. One row per agent over its first
    AGENT_SESSIONS graded entry sessions. Before AGENT_READ_NOT_BEFORE, or with fewer sessions, only counts are returned."""
    by: Dict[str, Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    for agent, day, direction, excess in calls:
        s = signed_excess(direction, excess)
        if s is not None:
            by[agent][day].append(s)
    out: List[Dict[str, Any]] = []
    for agent in sorted(by):
        days = sorted(by[agent])[:AGENT_SESSIONS]
        row: Dict[str, Any] = {"agent": agent, "sessions": len(days), "needed": AGENT_SESSIONS, "calls": sum(len(by[agent][d]) for d in days)}
        if today < AGENT_READ_NOT_BEFORE or len(days) < AGENT_SESSIONS:
            out.append({**row, "verdict": "not judged yet"})
            continue
        per = [sum(by[agent][d]) / len(by[agent][d]) for d in days]
        mean, t = sum(per) / len(per), tstat(per)
        if t is not None and t >= MULTIPLE_T and mean > 0:
            verdict = "beats the market"
        elif t is not None and t <= -MULTIPLE_T and mean < 0:
            verdict = "trails the market"
        else:
            verdict = "no difference from the market"
        out.append({**row, "first": days[0].isoformat(), "last": days[-1].isoformat(), "mean_bps": round(1e4 * mean, 1),
                    "t_over_sessions": None if t is None else round(t, 2), "verdict": verdict})
    return out


__all__ = ["AGENT_CALLS_SINCE", "AGENT_FIRST_LOOK", "AGENT_FIRST_LOOK_UNTIL", "AGENT_HORIZON_H", "AGENT_READ_NOT_BEFORE", "AGENT_SESSIONS",
           "PEER_FIRST_SESSION", "PEER_RULE_PREFIX", "PEER_SESSIONS", "agent_read", "peer_group", "peer_verdict"]
