"""
shared/utils/altdata_context.py

How the alternative-data stock features read in an agent's case file. Pure. Each of these was tested against returns and did not predict them;
the case file says so beside every one.
"""
from __future__ import annotations

import math
from typing import Callable, Dict

FEATURE_TEXT: Dict[str, Callable[[float], str]] = {
    "alt_wiki_attention": lambda v: f"Wikipedia readers of the company {math.exp(v):.1f}x their usual level over the past week",
    "alt_retail_rel_yoy": lambda v: f"Official US sales for its kind of store grew {v * 100:+.1f} points against all retail, year on year",
    "alt_transit_yoy": lambda v: f"Chokepoint transits by ships of its class {(math.exp(v) - 1) * 100:+.0f}% on a year earlier",
}


def describe(feature: str, value: float) -> str:
    return FEATURE_TEXT[feature](value)


__all__ = ["FEATURE_TEXT", "describe"]
