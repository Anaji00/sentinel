"""Grading of the recorded shock catch-up signals (S1, reports/Upgrade pre-registrations - 12 Nov.md; record-only, nothing reads the result).

Pure, no I/O. Input rows are dicts: day (the ledger row's session), ticker, gap and implied (as recorded), fwd (the name's simple return from that
session's close to the close five sessions later), same_direction (as recorded) and kind (the link kind of the strongest path).

closure = fwd x sign(gap) / |gap|, the share of the outstanding gap closed in the implied direction over the next five sessions, clipped to +-3 so a gap at
the 0.3% floor cannot dominate a mean (fixed here, before any signal is graded). Primary cell: same-direction signals only; opposite-direction signals are
reported separately and never pooled. Grading is refused until at least 200 same-direction signals over at least 30 recording days exist.
Bars (S1): (1) mean closure above 0 with the 95% date-cluster interval (one observation per day, days resampled, 10,000 draws) excluding 0; (2) the top
gap quintile closes at least as much as the bottom quintile; (3) peer_of and customer_link each judged alone (reported, same statistic).
"""
from __future__ import annotations

import math
from collections import defaultdict
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

CLIP = 3.0
MIN_SIGNALS = 200
MIN_DAYS = 30
DRAWS = 10_000
SEED = 20261122


def closure(gap: float, fwd: float) -> Optional[float]:
    """Share of the gap closed in its own direction, clipped; None for a zero gap or a missing move."""
    if not (isinstance(gap, (int, float)) and isinstance(fwd, (int, float)) and math.isfinite(gap) and math.isfinite(fwd)) or gap == 0:
        return None
    return float(max(-CLIP, min(CLIP, fwd * (1.0 if gap > 0 else -1.0) / abs(gap))))


def _by_day(rows: Sequence[Mapping[str, Any]]) -> Dict[Any, List[float]]:
    out: Dict[Any, List[float]] = defaultdict(list)
    for r in rows:
        c = closure(r.get("gap"), r.get("fwd"))
        if c is not None:
            out[r["day"]].append(c)
    return out


def _cell(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    by_day = _by_day(rows)
    allv = [c for v in by_day.values() for c in v]
    if not allv:
        return {"n": 0, "days": 0, "mean_closure": None, "ci95": None}
    day_means = np.array([np.mean(v) for v in by_day.values()])
    rng = np.random.default_rng(SEED)
    idx = rng.integers(0, len(day_means), size=(DRAWS, len(day_means)))
    boots = day_means[idx].mean(axis=1)
    lo, hi = np.percentile(boots, [2.5, 97.5])
    return {"n": len(allv), "days": len(by_day), "mean_closure": float(np.mean(allv)), "ci95": [float(lo), float(hi)]}


def _quintiles(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    pairs: List[Tuple[float, float]] = []
    for r in rows:
        c = closure(r.get("gap"), r.get("fwd"))
        if c is not None:
            pairs.append((abs(float(r["gap"])), c))
    if len(pairs) < 10:
        return {"ok": None, "top": None, "bottom": None}
    pairs.sort(key=lambda x: x[0])
    k = max(1, len(pairs) // 5)
    bottom, top = float(np.mean([c for _, c in pairs[:k]])), float(np.mean([c for _, c in pairs[-k:]]))
    return {"ok": bool(top >= bottom), "top": top, "bottom": bottom}


def grade(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """The S1 grading of recorded signals; refuses (ready False) below the registered sample."""
    same = [r for r in rows if r.get("same_direction") is True and r.get("fwd") is not None]
    opposite = [r for r in rows if r.get("same_direction") is False and r.get("fwd") is not None]
    days = len({r["day"] for r in same})
    if len(same) < MIN_SIGNALS or days < MIN_DAYS:
        return {"ready": False, "why": f"needs {MIN_SIGNALS} same-direction signals over {MIN_DAYS} days; have {len(same)} over {days}"}
    primary = _cell(same)
    primary["top_vs_bottom_quintile"] = _quintiles(same)
    primary["met"] = bool(primary["ci95"] and primary["ci95"][0] > 0 and primary["top_vs_bottom_quintile"]["ok"])
    kinds = sorted({str(r.get("kind")) for r in same})
    return {"ready": True, "primary": primary, "by_kind": {k: _cell([r for r in same if str(r.get("kind")) == k]) for k in kinds},
            "other_cells": {"opposite_direction": _cell(opposite)}}


__all__: List[str] = ["CLIP", "MIN_DAYS", "MIN_SIGNALS", "closure", "grade"]
