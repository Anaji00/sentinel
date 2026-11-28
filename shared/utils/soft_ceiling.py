"""A ceiling that keeps order.

Cutting a boosted score off at 0.995 ties every extreme event at one value: in the week to 27 Nov 2026, 31% of al_monitor headlines at
the top value, 10% of options flow and 3 to 6% of three other feeds sat on exactly 0.995, so the most unusual events could not be ranked.
Below the knee nothing changes. Above it the excess is squeezed into the room under the top, so a larger input still gives a larger score.
The knee is the highest alert cut (0.9) and the result is never above what the hard cut gave, so no event moves across any cut.
"""
from __future__ import annotations

import math

KNEE = 0.9
TOP = 0.995
SCALE = 0.15


def soft_ceiling(value: float) -> float:
    """value when at or below KNEE, else KNEE + (TOP - KNEE) x (1 - exp(-(value - KNEE) / SCALE)): below TOP, increasing."""
    if not math.isfinite(value):
        return TOP if value > 0 else 0.0
    if value <= KNEE:
        return value
    return KNEE + (TOP - KNEE) * (1.0 - math.exp(-(value - KNEE) / SCALE))
