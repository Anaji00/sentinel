"""The live right-or-wrong rule that matches the daily-price grade (audit R2, R3; owner, 27 Nov 2026). Registered in reports/Agent retool plan - 27 Nov.md,
note 5, before it was built. Pure but for reading the switch.

Since 24 Dec 2026 it reads the grade that enters at the first close after the call (after_call_spy): the one it read before starts a mid-session call at the
previous close and so counted the move that came before the call (reports/Agent layer changes - 24 Dec.md). It had never been switched on by choice.

The live verdict compared a price taken whenever the resolver swept with the entry quote, and disagreed with the stored daily-bar grade on 16-40% of rows
before 26 Nov. Under this rule a stock call is right when the stored daily-bar excess over SPY has the call's sign. A call within FLAT_BAND is recorded flat
once, with no verdict. Off unless AGENT_GRADE_RULE=daily_bar; rows judged under it say so in agent_predictions.grade_rule, and older rows say nothing.
"""
from __future__ import annotations

import os
from typing import Any, Mapping, Optional

SWITCH_ENV, SWITCH_ON = "AGENT_GRADE_RULE", "daily_bar"
BAR, LIVE, FLAT, UNPRICED = "bar_after_1", "live_1", "flat_1", "unpriced_1"
MAX_ATTEMPTS = 3            # gradings that found no close before a call is given up (services/agents/excess_grading.py)
WAIT, RIGHT, WRONG = "wait", "right", "wrong"


def enabled() -> bool:
    return os.getenv(SWITCH_ENV, "").strip().lower() == SWITCH_ON


def bar_verdict(direction: str, row: Optional[Mapping[str, Any]], flat_band: float) -> str:
    """WAIT, RIGHT, WRONG, FLAT or UNPRICED for an 'up' or 'down' call from its row's after-call grade.

    UNPRICED: no close was found on MAX_ATTEMPTS gradings (a halt, a delisting). Such a call waited unseen until it expired, and those are often the worst."""
    if not row:
        return WAIT
    if not row.get("after_call_graded_at") or row.get("after_call_spy") is None:
        return UNPRICED if int(row.get("after_call_attempts") or 0) >= MAX_ATTEMPTS else WAIT
    excess = float(row["after_call_spy"])
    if abs(excess) <= flat_band:
        return FLAT
    return RIGHT if (excess > 0) == (direction == "up") else WRONG


__all__ = ["BAR", "FLAT", "LIVE", "MAX_ATTEMPTS", "RIGHT", "SWITCH_ENV", "SWITCH_ON", "UNPRICED", "WAIT", "WRONG", "bar_verdict", "enabled"]
