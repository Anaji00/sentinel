"""How a scenario's percentages are named wherever they are shown. They are the model's own: nothing has checked them against what happened, so
a bare "72%" would read as odds (24 Dec 2026). The overall one says how well the evidence supports the title; it is not the chance of the top path,
and 51 of the 55 scenarios of 24 to 31 Dec 2026 gave the two different figures, the overall one higher. Pure."""
from __future__ import annotations

from typing import Any

TITLE = "Evidence for the title, model's own estimate (not checked)"
WEIGHTS_NOTE = "Percentages are the model's own estimates. They have not been checked against what happened, so they are not odds."


def _points(value: Any) -> str:
    return f"{value:.0f}" if isinstance(value, (int, float)) and not isinstance(value, bool) else ""


def estimate(value: Any) -> str:
    """The overall figure, named."""
    points = _points(value)
    return f"{TITLE}: {points}%" if points else f"{TITLE}: none given"


def weight(value: Any) -> str:
    """One path's figure, named."""
    points = _points(value)
    return f"model weight {points}%" if points else "no model weight"


__all__ = ["TITLE", "WEIGHTS_NOTE", "estimate", "weight"]
