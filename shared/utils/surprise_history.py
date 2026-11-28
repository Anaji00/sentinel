"""An earnings surprise scored against the issuer's own past surprises, read from the stored `earnings_surprises` table.

The live scorer keeps that history in a Redis average that is never written: the first-sight path raises before the code that saves it, so
every surprise is a first sight and the "how unusual for this issuer" branch has never run (found 26 Nov 2026). The stored table is the
durable copy. Off unless EARNINGS_SURPRISE_HISTORY=1, because it changes a live score (replay R-EARN, 27 Nov 2026).
"""
from __future__ import annotations

import math
import os
from typing import Optional, Sequence

FLAG = "EARNINGS_SURPRISE_HISTORY"
Z_FLAG = "EARNINGS_SURPRISE_Z"
MIN_PAST = 3
SD_FLOOR_PCT = 5.0          # surprises are in percent; a very steady issuer must not turn a 2-point miss into a certainty


def history_enabled() -> bool:
    """The upcoming-report volatility term (passed replay R-EARN)."""
    return os.getenv(FLAG, "0").strip() == "1"


def surprise_z_enabled() -> bool:
    """The surprise-against-history score. Separate and off: R-EARN found it no better, with 35% of scores on its 0.3 floor."""
    return os.getenv(Z_FLAG, "0").strip() == "1"


def history_volatility(past: Sequence[float]) -> Optional[float]:
    """How unpredictable the issuer has been: sd of its past signed surprises over 10 points, capped at 1 (the pre-announcement
    scorer's own scale). None with fewer than MIN_PAST past surprises."""
    values = [float(v) for v in past if v is not None and math.isfinite(float(v))]
    if len(values) < MIN_PAST:
        return None
    mean = sum(values) / len(values)
    return min(1.0, math.sqrt(sum((v - mean) ** 2 for v in values) / len(values)) / 10.0)


def history_surprise_score(abs_surprise: float, past: Sequence[float]) -> Optional[float]:
    """The live branch's mapping, min(1, max(0.3, |z| / 4)), with z = (|surprise| - mean past |surprise|) / max(sd, 5 points). None with
    fewer than MIN_PAST past surprises, so the caller scores the size alone."""
    values = [abs(float(v)) for v in past if v is not None and math.isfinite(float(v))]
    if len(values) < MIN_PAST or not math.isfinite(abs_surprise):
        return None
    mean = sum(values) / len(values)
    sd = math.sqrt(sum((v - mean) ** 2 for v in values) / len(values))
    z = (abs(abs_surprise) - mean) / max(sd, SD_FLOOR_PCT)
    return min(1.0, max(0.3, abs(z) / 4.0))
