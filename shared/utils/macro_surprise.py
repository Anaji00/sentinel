"""How unusual a macro release is, in units of that indicator's own typical change.

One absolute cut-off (0.15) was applied to every indicator, so jobless claims one person off forecast scored as significant and a tenth on unemployment
did not. The surprise is divided by the spread of the indicator's own past release-to-release changes, the usual standardisation for announcement
effects. The spread is robust (median absolute value), so one extreme month does not set the scale. Pure.
"""
from __future__ import annotations

import math
from statistics import median
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

MIN_CHANGES = 8                 # fewer past changes than this is no scale
MAD_TO_SIGMA = 1.4826
# (sigma, score), highest first; below the last one the release is in line.
BANDS = ((2.5, 0.90), (1.5, 0.75), (0.75, 0.60))
IN_LINE_SCORE = 0.35
# Without a scale nothing is called significant (0.70 and up): the size is unknown, not large.
UNSCALED_SCORE = 0.60
UNSCALED_MIN_PCT = 5.0


def past_changes(read: Callable[[List[Mapping[str, Any]]], Optional[Dict[str, Any]]], observations: Sequence[Mapping[str, Any]]) -> List[float]:
    """Each earlier release's change from the one before it. `read` turns observations (newest first) into {actual, previous}; the latest release
    is left out, since it is the one being measured."""
    out: List[float] = []
    for k in range(1, len(observations)):
        release = read(list(observations[k:]))
        if release and release.get("previous") is not None:
            out.append(float(release["actual"]) - float(release["previous"]))
    return out


def typical_change(changes: Sequence[float]) -> Optional[float]:
    """The indicator's usual change, or None with too little history or a series that never moves."""
    usable = [abs(c) for c in changes if math.isfinite(c)]
    if len(usable) < MIN_CHANGES:
        return None
    scale = MAD_TO_SIGMA * median(usable)
    if scale <= 0:                                      # more than half were unchanged, as a rounded rate often is
        moved = [c for c in usable if c > 0]
        scale = sum(moved) / len(usable) if moved else 0.0
    return scale if scale > 0 else None


def sigmas(surprise: float, scale: Optional[float]) -> Optional[float]:
    return surprise / scale if scale and math.isfinite(surprise) else None


def score(surprise: float, surprise_pct: float, scale: Optional[float]) -> float:
    z = sigmas(surprise, scale)
    if z is None:
        return UNSCALED_SCORE if abs(surprise_pct) >= UNSCALED_MIN_PCT else IN_LINE_SCORE
    return next((s for cut, s in BANDS if abs(z) >= cut - 1e-9), IN_LINE_SCORE)


__all__ = ["BANDS", "IN_LINE_SCORE", "MIN_CHANGES", "UNSCALED_SCORE", "past_changes", "score", "sigmas", "typical_change"]
