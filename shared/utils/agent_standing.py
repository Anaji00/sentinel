"""Which producers may influence anything. Pure but for reading the environment.

A producer is record-only until it is proven: its calls are recorded and graded, it has no weight in the combined view and its track record sizes nothing.
Proven means it passed the registered bar (reports/Agent retool plan - 27 Nov.md: net beta-adjusted excess per entry session, at least 20 sessions, t of at
least 2.5, positive in both halves), measured since 24 Dec 2026 from the first close after each call (agent_predictions.after_call_beta). Promotion is the owner's act, by naming the producer in AGENT_PROVEN; nothing promotes itself (27 Nov 2026).
"""
from __future__ import annotations

import os
from typing import FrozenSet, Iterable, List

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


# The same prompt and rules under another name: agreement between these is one opinion said twice.
_SAME_FAMILY = {"analyst_shadow": "analyst_agent"}


def family(producer: str) -> str:
    """The agent a producer belongs to. A side series shares its agent's trigger, prices and often its answer, so it is not a second opinion."""
    base = str(producer or "").split(".", 1)[0]
    return _SAME_FAMILY.get(base, base)


def promotion_problems(known: Iterable[str], disabled: Iterable[str], labels: Iterable[str] = ()) -> List[str]:
    """Why a name in AGENT_PROVEN would change nothing. Since 24 December 2026 a promoted side series ("agent.baseline") publishes its own bulletin, and the
    combined view speaks only where producers of two families are on the same stock."""
    proven, known, disabled = sorted(proven_agents()), set(known), set(disabled)
    labels = set(labels)

    def runs(name: str) -> bool:
        agent, _, label = name.partition(".")
        return agent in known and (not label or label in labels)

    out = [f"{n}: no such agent or series" for n in proven if not runs(n)]
    out += [f"{n}: switched off in AGENTS_DISABLED" for n in proven if n.partition(".")[0] in disabled]
    live = {family(n) for n in proven if runs(n) and n.partition(".")[0] not in disabled}
    if len(live) == 1:
        out.append(f"only {next(iter(live))} is proven, and the combined view needs two independent agents on a stock")
    if proven and "consensus_engine" in disabled:
        out.append("consensus_engine is switched off, so there is no combined view to move")
    return out


__all__ = ["PROVEN_ENV", "RECORD_ONLY_SUMMARY", "family", "influences", "promotion_problems", "proven_agents", "sizing_win_prob"]
