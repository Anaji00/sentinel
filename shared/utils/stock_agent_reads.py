"""Two readings of the stock agent's graded calls (24 December 2026, "reports/Agent recommendations pre-registration - 24 Dec.md"). Pure; report only.

`against_rule` is the read registered on 15 December (item 5): where the model's side is not the free rule's, who was right. `cited_rows` groups calls by the
kind of evidence they rested on; it is exploratory, because one call cites several kinds and the kinds were not chosen in advance.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from statistics import mean
from typing import Any, Dict, Iterable, List, Sequence, Tuple

from shared.utils.grades_v2 import tstat

NEEDED, PASS_T = 126, 1.5
MIN_SHOWN = 20                         # entry sessions before a kind of evidence is given a figure


def against_rule(rows: Iterable[Tuple[date, float]]) -> Dict[str, Any]:
    """`rows`: (entry session, the model's signed excess) for calls whose free rule named the other side on the same stock and session. The rule's result is
    the same number with the sign turned, so the difference is twice it. Counts only until NEEDED sessions, then those sessions are judged once."""
    by: Dict[date, List[float]] = defaultdict(list)
    for entry, signed in rows:
        by[entry].append(2.0 * signed)
    kept = sorted(by)[:NEEDED]
    out: Dict[str, Any] = {"calls": sum(len(by[d]) for d in kept), "entry_sessions": len(kept), "needed": NEEDED, "verdict": "not judged yet"}
    if len(kept) >= NEEDED:
        daily = [mean(by[d]) for d in kept]
        t = tstat(daily)
        out.update(mean_bps=round(1e4 * mean(daily), 1), t=None if t is None else round(t, 2),
                   verdict="keep: better than the rule where they differ" if t is not None and t >= PASS_T else "stop the model's direction call")
    return out


def cited_rows(calls: Iterable[Tuple[str, date, float, Sequence[str]]]) -> List[Dict[str, Any]]:
    """`calls`: (agent, entry session, signed excess, kinds cited for the call). One row per agent and kind."""
    by: Dict[Tuple[str, str], Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    for agent, entry, signed, kinds in calls:
        for kind in set(kinds):
            by[(agent, kind)][entry].append(signed)
    out: List[Dict[str, Any]] = []
    for (agent, kind), days in sorted(by.items()):
        row: Dict[str, Any] = {"agent": agent, "evidence": kind, "calls": sum(map(len, days.values())), "entry_sessions": len(days),
                               "verdict": "exploratory, not judged"}
        if len(days) >= MIN_SHOWN:
            row.update(mean_bps=round(1e4 * mean(mean(v) for v in days.values()), 1),
                       right_share=round(mean(sum(x > 0 for x in v) / len(v) for v in days.values()), 3))
        out.append(row)
    return out


__all__ = ["MIN_SHOWN", "NEEDED", "PASS_T", "against_rule", "cited_rows"]
