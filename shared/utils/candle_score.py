"""Stock price-bar score v2: how large the block's move is beside the stock's own usual move at that width. Pure.

Registered as CB (reports/Upgrade pre-registrations - 12 Nov.md, 5 Dec 2026). Off unless CANDLE_SCORE_V2 is set. It says the size of a
move is unusual for the stock, nothing about direction or what follows."""
from __future__ import annotations

import math
import os
import statistics
from typing import Optional, Sequence

FLAG = "CANDLE_SCORE_V2"
MIN_RETURNS = 20
USUAL_FLOOR = 0.0005
HALF = 8.0 / 3.0                      # a move 4 times the usual scores 0.6, the publishing gate
TOP = 0.995
BAND_EDGES = (0.6, 0.7, 0.8, 0.9)
SIGNIFICANT = 0.7


def enabled() -> bool:
    return os.getenv(FLAG, "0") == "1"


def usual_move(closes: Sequence[float]) -> Optional[float]:
    """closes: completed blocks, oldest first. The median absolute change from one to the next, or None below MIN_RETURNS."""
    got = [abs(b / a - 1.0) for a, b in zip(closes, closes[1:]) if a > 0 and b > 0 and math.isfinite(a) and math.isfinite(b)]
    if len(got) < MIN_RETURNS:
        return None
    return max(statistics.median(got), USUAL_FLOOR)


def score(move: float, usual: float) -> float:
    r = abs(move) / usual
    return min(TOP, r / (r + HALF))


def band(value: float) -> int:
    """0 below the gate, then 1 to 4."""
    return int(sum(value >= edge - 1e-9 for edge in BAND_EDGES))      # a plain int: it is stored in the block as JSON
