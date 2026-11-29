"""Record-only checks on the stock model: the registered B1 retirement statistic, how unlike its training data today's names are, and
whether the ranked set depends on data from after the day it is ranked. Pure; nothing reads these to trade, gate or select.

  cusum_step / cusum_series   MODEL_TRIALS.md, "Retirement rules" (5 Nov 2026): S = max(0, S + 0.036 - z), z the month's B1 net return over
                              its trailing 24-month volatility; S at 6 opens a formal review, never an automatic retirement. The constants
                              are the registration's and are not parameters here. The note does not say whether the month being scored is in
                              its own volatility: this takes the 24 months BEFORE it, so a bad month cannot soften its own score. Fewer than
                              MIN_VOL_MONTHS earlier months gives no value.
  dissimilarity               after FreqAI's dissimilarity index: each row's distance to the nearest training row, over the mean distance
                              between training rows. Larger means further from anything the model saw. No threshold is set here.
  ranked_set / truncation_gap the names score_latest would rank at a row, from the full panel and from the panel cut at that row. Any
                              difference means the ranked set used the future. It checks the LIVE scoring path; the walk-forward's test
                              cross-section has a separate forward-price filter that this does not exercise.
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import numpy as np

from shared.utils import factor_model as fm

CUSUM_DRIFT = 0.036
CUSUM_REVIEW = 6.0
VOL_MONTHS = 24
MIN_VOL_MONTHS = 12


def cusum_step(s: float, net_return: float, trailing_vol: float) -> float:
    if not (math.isfinite(s) and math.isfinite(net_return) and math.isfinite(trailing_vol)) or trailing_vol <= 0:
        raise ValueError("the statistic needs a finite return and a positive volatility")
    return max(0.0, s + CUSUM_DRIFT - net_return / trailing_vol)


def cusum_series(forward: Sequence[float], history: Sequence[float]) -> List[Dict[str, Any]]:
    """One row per forward month. `history` is the monthly net returns before the forward record, oldest first; it only supplies the
    volatility. A month without enough earlier months has no z and leaves S where it was."""
    seen = [float(x) for x in history]
    s, out = 0.0, []
    for r in forward:
        window = seen[-VOL_MONTHS:]
        vol = float(np.std(window, ddof=1)) if len(window) >= MIN_VOL_MONTHS else 0.0
        if vol > 0:
            s = cusum_step(s, float(r), vol)
            out.append({"z": round(float(r) / vol, 4), "s": round(s, 4), "review": s >= CUSUM_REVIEW})
        else:
            out.append({"z": None, "s": round(s, 4), "review": s >= CUSUM_REVIEW})
        seen.append(float(r))
    return out


def _nearest(a: np.ndarray, b: np.ndarray, skip_self: bool = False, chunk: int = 256) -> np.ndarray:
    out = np.empty(len(a))
    for k in range(0, len(a), chunk):
        d = np.sqrt(((a[k: k + chunk, None, :] - b[None, :, :]) ** 2).sum(axis=2))
        if skip_self:
            for j in range(len(d)):
                d[j, k + j] = np.inf
        out[k: k + chunk] = d.min(axis=1)
    return out


def dissimilarity(train: np.ndarray, rows: np.ndarray, sample: int = 2000, seed: int = 7) -> Optional[np.ndarray]:
    """DI per row of `rows` against a fixed random sample of `train` (both [n, features], rank space; a missing value counts as the middle
    rank, 0). None with under two training rows or no spread."""
    t = np.nan_to_num(np.asarray(train, dtype=float), nan=0.0)
    x = np.nan_to_num(np.asarray(rows, dtype=float), nan=0.0)
    if t.ndim != 2 or x.ndim != 2 or len(t) < 2 or t.shape[1] != x.shape[1]:
        return None
    if len(t) > sample:
        t = t[np.random.default_rng(seed).choice(len(t), sample, replace=False)]
    total, pairs = 0.0, 0
    for k in range(0, len(t), 256):
        d = np.sqrt(((t[k: k + 256, None, :] - t[None, :, :]) ** 2).sum(axis=2))
        total, pairs = total + float(d.sum()), pairs + d.size
    spread = total / (pairs - len(t))            # the zero self-distances are not pairs
    if not spread > 0:
        return None
    return _nearest(x, t) / spread


DI_STEP = 21                # sessions between sampled cross-sections
DI_REFERENCE = 12           # the most recent sampled months, scored the same way, so today's figure has something to be read against
DI_MAX_TRAIN_DATES = 60
DI_MIN_TRAIN_ROWS = 500
DI_TOP = 10


def di_report(train: np.ndarray, reference: Sequence[np.ndarray], today: np.ndarray, names: Sequence[str]) -> Optional[Dict[str, Any]]:
    """Today's dissimilarity per stock against `train`, summarised beside the medians of the `reference` months scored against the same rows."""
    now = dissimilarity(train, today)
    if now is None or not len(now):
        return None
    past = [float(np.median(d)) for d in (dissimilarity(train, rows) for rows in reference if len(rows)) if d is not None]
    median = float(np.median(now))
    order = np.argsort(-now)[:DI_TOP]
    return {"applied": False, "names": int(len(now)), "train_rows": int(len(train)), "median": round(median, 4),
            "p95": round(float(np.percentile(now, 95)), 4), "max": round(float(now.max()), 4),
            "most_unlike": {str(names[i]): round(float(now[i]), 4) for i in order},
            "reference_medians": [round(x, 4) for x in past],
            "median_percentile_of_reference": round(sum(x <= median for x in past) / len(past), 3) if past else None}


def di_record(panel: "fm.Panel") -> Optional[Dict[str, Any]]:
    """The record for the panel's last session. Training rows come from cross-sections older than the reference months, one every DI_STEP
    sessions; all are in the model's rank space. None when the history is too short."""
    feats = fm.features(panel)
    last = len(panel.dates) - 1

    def section(row: int) -> Tuple[np.ndarray, List[str]]:
        ok = fm._eligible(panel, row)
        X = fm._cross_section(feats, row, ok, nan_ok=True)
        keep = np.flatnonzero(ok & fm._complete(X))
        return X[keep], [panel.tickers[j] for j in keep]

    reference = [section(last - DI_STEP * k)[0] for k in range(1, DI_REFERENCE + 1) if last - DI_STEP * k >= 0]
    first_train = last - DI_STEP * (DI_REFERENCE + 1)
    blocks = [section(row)[0] for row in range(first_train, -1, -DI_STEP)[:DI_MAX_TRAIN_DATES]] if first_train >= 0 else []
    blocks = [b for b in blocks if len(b)]
    train = np.vstack(blocks) if blocks else np.empty((0, 0))
    if len(train) < DI_MIN_TRAIN_ROWS:
        return None
    today, names = section(last)
    report = di_report(train, reference, today, names)
    return None if report is None else {"as_of": str(panel.dates[last])[:10], **report}


def ranked_set(panel: "fm.Panel", row: int, feats: Optional[Dict[str, np.ndarray]] = None) -> Set[str]:
    """The tickers score_latest would rank if `row` were the newest session."""
    feats = feats if feats is not None else fm.features(panel)
    ok = fm._eligible(panel, row)
    X = fm._cross_section(feats, row, ok, nan_ok=True)
    return {panel.tickers[j] for j in np.flatnonzero(ok & fm._complete(X))}


def truncation_gap(panel: "fm.Panel", row: int) -> Dict[str, Set[str]]:
    """{'only_full': ..., 'only_cut': ...} between ranking `row` with and without the later sessions. Both empty is a pass."""
    T = len(panel.dates)
    extra = {k: (v[: row + 1] if isinstance(v, np.ndarray) and v.ndim >= 1 and v.shape[0] == T else v)
             for k, v in panel.extra.items() if not k.startswith("_")}
    cut = fm.Panel(panel.dates[: row + 1], panel.tickers, panel.close[: row + 1].copy(), panel.high[: row + 1].copy(),
                   panel.volume[: row + 1].copy(), extra)
    full = fm.Panel(panel.dates, panel.tickers, panel.close, panel.high, panel.volume,
                    {k: v for k, v in panel.extra.items() if not k.startswith("_")})
    a, b = ranked_set(full, row), ranked_set(cut, row)
    return {"only_full": a - b, "only_cut": b - a}


__all__ = ["CUSUM_DRIFT", "CUSUM_REVIEW", "MIN_VOL_MONTHS", "VOL_MONTHS", "cusum_series", "cusum_step", "dissimilarity", "ranked_set",
           "truncation_gap"]
