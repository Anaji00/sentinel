"""The live right-or-wrong rule that matches the daily-price grade (audit R2, R3; owner, 27 Nov 2026). Registered in reports/Agent retool plan - 27 Nov.md,
note 5, before it was built. Pure but for reading the switch.

The live verdict compared a price taken whenever the resolver swept with the entry quote, and disagreed with the stored daily-bar grade on 16-40% of rows
before 26 Nov. Under this rule a stock call is right when the stored daily-bar excess over SPY has the call's sign. A call within FLAT_BAND is recorded flat
once, with no verdict. Off unless AGENT_GRADE_RULE=daily_bar; rows judged under it say so in agent_predictions.grade_rule, and older rows say nothing.
"""
from __future__ import annotations

import os
from typing import Any, Mapping, Optional

SWITCH_ENV, SWITCH_ON = "AGENT_GRADE_RULE", "daily_bar"
BAR, LIVE, FLAT, NO_WINDOW = "bar_spy_1", "live_1", "flat_1", "no_window_1"
WAIT, RIGHT, WRONG = "wait", "right", "wrong"


def enabled() -> bool:
    return os.getenv(SWITCH_ENV, "").strip().lower() == SWITCH_ON


def bar_verdict(direction: str, row: Optional[Mapping[str, Any]], flat_band: float) -> str:
    """WAIT, RIGHT, WRONG, FLAT or NO_WINDOW for an 'up' or 'down' call from its row's daily-bar grade.

    NO_WINDOW: both returns are exactly zero, which is a window that starts and ends on one close (a Friday 24-hour call), not a market that did not move."""
    if not row or not row.get("excess_graded_at") or row.get("excess_spy") is None:
        return WAIT
    if row.get("stock_return") == 0 and row.get("spy_return") == 0:
        return NO_WINDOW
    excess = float(row["excess_spy"])
    if abs(excess) <= flat_band:
        return FLAT
    return RIGHT if (excess > 0) == (direction == "up") else WRONG


__all__ = ["BAR", "FLAT", "LIVE", "NO_WINDOW", "RIGHT", "SWITCH_ENV", "SWITCH_ON", "WAIT", "WRONG", "bar_verdict", "enabled"]
