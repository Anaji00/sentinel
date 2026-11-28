"""Which producers may influence anything. Pure but for reading the environment.

A producer is record-only until it is proven: its calls are recorded and graded, it has no weight in the combined view and its track record sizes nothing.
Proven means it passed the registered bar (reports/Agent retool plan - 27 Nov.md: net beta-adjusted excess per entry session, at least 20 sessions, t of at
least 2.5, positive in both halves). Promotion is the owner's act, by naming the producer in AGENT_PROVEN; nothing promotes itself (27 Nov 2026).
"""
from __future__ import annotations

import os
from typing import FrozenSet

PROVEN_ENV = "AGENT_PROVEN"

RECORD_ONLY_SUMMARY = "No combined view: every agent is record-only until it passes the registered test."


def proven_agents() -> FrozenSet[str]:
    return frozenset(n.strip() for n in os.getenv(PROVEN_ENV, "").split(",") if n.strip())


def sizing_win_prob(measured: float, proven: bool) -> float:
    """The win rate a size may be computed from. A record-only producer's record can lower it but never raise it above a coin flip: replacing it with 0.5
    would have sized a losing record higher than its own measurement did (code review, 27 Nov 2026)."""
    return measured if proven else min(measured, 0.5)


def influences(agent_name: str) -> bool:
    """Whether this producer's opinions and record may move the combined view or a size. A side series ('agent.baseline') is its own producer."""
    return str(agent_name or "") in proven_agents()


__all__ = ["PROVEN_ENV", "RECORD_ONLY_SUMMARY", "influences", "proven_agents", "sizing_win_prob"]
