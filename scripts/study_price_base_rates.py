"""How often did US stocks fall after this kind of day? Base rates from `daily_bars`, registered before the run in
"reports/Price pattern base rates pre-registration - 26 Dec.md". Read only: every session is opened read-only, nothing is written.

    docker exec -i -w /app -e PYTHONPATH=/app -e OMP_NUM_THREADS=1 sentinel-factor-model python - < scripts/study_price_base_rates.py > base_rates.json

One pass over the tickers, a few hundred at a time. Only per-day sums and histograms are kept, so memory does not grow with the history.

With `-e STUDY=model_floor` it measures one thing instead: how the stock model's $3 floor on split-adjusted closes changes which stocks its
thousand-name universe holds, and what that does to two plain rankings (`model_floor`). About 0.5 GB.
With `-e STUDY=filings` it counts what followed each kind of 8-K, and how often a stock stayed inside the page's five-day swing.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import re
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

HORIZONS = (1, 5, 20)
SPLIT_DAY = date(2021, 7, 1)            # the two halves of the history
MIN_PRICE, MIN_ADV, LARGE_ADV = 5.0, 5e6, 50e6
MIN_BARS = 64                           # the stock page's own lookback is 65 closes
CAP = 1.0                               # a forward return counts for at most +100% in a mean; medians and shares are not capped
COST = 0.0020
BATCH, PAUSE = 100, 0.3
SPLIT_RATIOS = np.array([1.5, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100])
EDGES = np.linspace(-0.5, 0.5, 1001)    # 0.1 point bins for the medians
VOL_EDGES = np.array([0.015, 0.025, 0.035, 0.05, 0.08])     # daily volatility of the 60 sessions before: the "equally volatile" groups
SWING_EDGES = np.linspace(0.0, 10.0, 1001)
SPLITS_URL = "https://data.alpaca.markets/v1/corporate-actions"
_NY = ZoneInfo("America/New_York")
ITEM = re.compile(r"\b([1-9]\.[0-9]{2}):")


def newey_west_t(x: np.ndarray, lags: int) -> Optional[float]:
    n = len(x)
    if n < 20:
        return None
    c = x - x.mean()
    var = float(c @ c) / n
    for lag in range(1, min(lags, n - 1) + 1):
        var += 2.0 * (1.0 - lag / (lags + 1.0)) * float(c[lag:] @ c[:-lag]) / n
    return float(x.mean() / math.sqrt(var / n)) if var > 0 else None


def looks_like_split(ratio: np.ndarray) -> np.ndarray:
    """An open that is almost exactly a split multiple of the close before it is an unadjusted split, not a gap."""
    r = np.where(ratio >= 1.0, ratio, 1.0 / np.maximum(ratio, 1e-9))
    return (np.abs(r[:, None] / SPLIT_RATIOS[None, :] - 1.0) < 0.01).any(axis=1)


def regimes(close: np.ndarray, volume: np.ndarray) -> Dict[str, np.ndarray]:
    """shared/utils/stock_signals.detect_stock_trend_and_regime for every day at once, on the 65 closes the stock page reads."""
    n = len(close)
    out = {k: np.zeros(n, dtype=bool) for k in ("breakout_accumulation", "distribution_breakdown", "parabolic_exhaustion",
                                                "vol_compression_coil", "uptrend_steady", "downtrend_steady", "mean_reverting_chop")}
    if n < 65:
        return out
    i = np.arange(64, n)
    r5, r20 = (close[i] / close[i - 5] - 1) * 100, (close[i] / close[i - 20] - 1) * 100
    step = np.abs(np.diff(close, prepend=close[0]))
    path = np.cumsum(step)
    er = np.abs(close[i] - close[i - 20]) / np.maximum(path[i] - path[i - 20], 1e-12)
    lr = np.diff(np.log(close), prepend=np.log(close[0]))
    rv10 = sliding_window_view(lr, 10).std(axis=1, ddof=1)[i - 9]
    rv60 = sliding_window_view(lr, 60).std(axis=1, ddof=1)[i - 59]
    ratio = np.where(rv60 > 1e-9, rv10 / np.maximum(rv60, 1e-12), 1.0)
    trail = sliding_window_view(volume, 20)[i - 20]
    sd = trail.std(axis=1, ddof=1)
    vz = np.where(sd > 1e-9, (volume[i] - trail.mean(axis=1)) / np.maximum(sd, 1e-12), 0.0)
    left = np.ones(len(i), dtype=bool)
    for name, hit in (("parabolic_exhaustion", (r5 >= 12) & (r20 >= 25) & (ratio >= 1.4)),
                      ("breakout_accumulation", (r5 >= 4) & (er >= 0.45) & (vz >= 1.8)),
                      ("distribution_breakdown", (r5 <= -4) & (er >= 0.45) & (vz >= 1.8)),
                      ("vol_compression_coil", (ratio <= 0.62) & (np.abs(r5) < 3)),
                      ("uptrend_steady", (r20 >= 6) & (er >= 0.40)),
                      ("downtrend_steady", (r20 <= -6) & (er >= 0.40)),
                      ("mean_reverting_chop", np.ones(len(i), dtype=bool))):
        out[name][i] = hit & left
        left &= ~hit
    return out


def price_patterns(o: np.ndarray, h: np.ndarray, lo: np.ndarray, c: np.ndarray, v: np.ndarray) -> Dict[str, np.ndarray]:
    """Every registered price pattern as a yes or no per bar, known at that bar's close."""
    n = len(c)
    prev = np.concatenate([[np.nan], c[:-1]])
    with np.errstate(all="ignore"):
        gap, day, intra = o / prev - 1.0, c / prev - 1.0, c / o - 1.0
        csv = np.concatenate([[0.0], np.cumsum(v)])
        usual = np.full(n, np.nan)
        usual[20:] = (csv[20:n] - csv[:n - 20]) / 20.0
        rvol = v / np.where(usual > 0, usual, np.nan)
        out: Dict[str, np.ndarray] = {}
        for a, b, label in ((0.02, 0.05, "2-5%"), (0.05, 0.10, "5-10%"), (0.10, 0.20, "10-20%"), (0.20, 9.0, "20%+")):
            out[f"gap_up {label}"] = (gap >= a) & (gap < b)
            out[f"gap_down {label}"] = (gap <= -a) & (gap > -b)
        out["gap_up 5%+, closed above open"] = (gap >= 0.05) & (intra > 0)
        out["gap_up 5%+, closed below open"] = (gap >= 0.05) & (intra < 0)
        out["gap_down 5%+, closed above open"] = (gap <= -0.05) & (intra > 0)
        out["gap_down 5%+, closed below open"] = (gap <= -0.05) & (intra < 0)
        for a, b, label in ((0.05, 0.08, "5-8%"), (0.08, 0.15, "8-15%"), (0.15, 9.0, "15%+")):
            out[f"day_up {label}"] = (day >= a) & (day < b)
            out[f"day_down {label}"] = (day <= -a) & (day > -b)
        out["volume 3x+, up day"] = (rvol >= 3) & (day > 0.01)
        out["volume 3x+, down day"] = (rvol >= 3) & (day < -0.01)
        out["volume 3x+, flat day"] = (rvol >= 3) & (np.abs(day) <= 0.01)
        five = np.full(n, np.nan)
        five[5:] = c[5:] / c[:-5] - 1.0
        out["5-day rise 25%+"], out["5-day fall 25%+"] = five >= 0.25, five <= -0.25
        up = (day > 0).astype(int)
        down = (day < 0).astype(int)
        for arr, name in ((up, "five up days in a row"), (down, "five down days in a row")):
            m = np.zeros(n, dtype=bool)
            if n >= 5:
                m[4:] = sliding_window_view(arr, 5).sum(axis=1) == 5
            out[name] = m
        new_high, new_low = np.zeros(n, dtype=bool), np.zeros(n, dtype=bool)
        if n > 252:
            new_high[252:] = c[252:] > sliding_window_view(h, 252).max(axis=1)[:n - 252]
            new_low[252:] = c[252:] < sliding_window_view(lo, 252).min(axis=1)[:n - 252]
        out["first new 52-week high in 20 days"], out["first new 52-week low in 20 days"] = first_in(new_high, 20), first_in(new_low, 20)
        second = np.zeros(n, dtype=bool)                          # rule_trial_second_leg: an 8% fall after another in the six weeks before
        falls = np.flatnonzero(day <= -0.08)
        if len(falls) > 1:
            near = np.diff(falls)
            second[falls[1:][near <= 30]] = True
        out["second 8% fall in six weeks"] = second
    return out


def first_in(mask: np.ndarray, gap: int) -> np.ndarray:
    """The days of `mask` with no other such day in the `gap` bars before."""
    out = np.zeros(len(mask), dtype=bool)
    last = -10**9
    for i in np.flatnonzero(mask):
        if i - last > gap:
            out[i] = True
        last = i
    return out


def clusters(rows: Sequence[Tuple[date, date, str, float]], window: int = 15, need: int = 3, usd: float = 250_000.0) -> List[date]:
    """Filing days on which the page's insider cluster is first knowable: `need` owners and `usd` traded within `window` days, once in 30 days."""
    rows = sorted(rows)
    out: List[date] = []
    for k, (filed, _, _, _) in enumerate(rows):
        if k + 1 < len(rows) and rows[k + 1][0] == filed or out and (filed - out[-1]).days <= 30:
            continue
        near = [r for r in rows[:k + 1] if (filed - r[1]).days <= window]
        if len({r[2] for r in near}) >= need and sum(r[3] for r in near) >= usd:
            out.append(filed)
    return out


class Tally:
    """Per pattern: sums by session for the day-level test, counts for the shares, and a histogram for the median."""

    def __init__(self, sessions: int):
        self.T = sessions
        self.sum = defaultdict(lambda: np.zeros((len(HORIZONS), sessions)))
        self.n = defaultdict(lambda: np.zeros((len(HORIZONS), sessions), dtype=np.int64))
        self.fell = defaultdict(lambda: np.zeros(len(HORIZONS), dtype=np.int64))
        self.under = defaultdict(lambda: np.zeros(len(HORIZONS), dtype=np.int64))
        self.hist = defaultdict(lambda: np.zeros((len(HORIZONS), len(EDGES) + 1), dtype=np.int64))
        self.move = defaultdict(lambda: np.zeros(len(HORIZONS)))
        self.day0 = defaultdict(lambda: np.zeros(3))              # open to close on the day itself: n, fell, sum
        groups = len(VOL_EDGES) + 1
        self.swing = np.zeros((groups, 3), dtype=np.int64)                       # inside, below, above one expected five-day move
        self.swing_size = np.zeros((groups, len(SWING_EDGES) + 1), dtype=np.int64)
        self.vol_n = defaultdict(lambda: np.zeros((len(HORIZONS), groups, sessions), dtype=np.int32))
        self.vol_sum = defaultdict(lambda: np.zeros((len(HORIZONS), groups, sessions)))      # kept for the two comparison groups only
        self.vol_fell = defaultdict(lambda: np.zeros((len(HORIZONS), groups), dtype=np.int64))

    def add(self, name: str, at: np.ndarray, raw: np.ndarray, spy: np.ndarray, scaled: np.ndarray, intra: np.ndarray, vol: np.ndarray) -> None:
        for k in range(len(HORIZONS)):
            ok = np.isfinite(raw[k, :]) & np.isfinite(spy[k, :])
            r, ex, days = raw[k, ok], raw[k, ok] - spy[k, ok], at[ok]
            if not len(r):
                continue
            np.add.at(self.sum[name][k], days, np.minimum(r, CAP) - spy[k, ok])
            np.add.at(self.n[name][k], days, 1)
            self.fell[name][k] += int((r < 0).sum())
            self.under[name][k] += int((ex < 0).sum())
            self.hist[name][k] += np.bincount(np.searchsorted(EDGES, ex), minlength=len(EDGES) + 1)
            g = vol[ok]
            np.add.at(self.vol_n[name][k], (g, days), 1)
            if name.split(" | ")[0].startswith("any"):
                np.add.at(self.vol_sum[name][k], (g, days), np.minimum(r, CAP) - spy[k, ok])
                self.vol_fell[name][k] += np.bincount(g, weights=r < 0, minlength=len(VOL_EDGES) + 1).astype(np.int64)
            s = scaled[k, ok]
            self.move[name][k] += float(np.nansum(np.where(np.isfinite(s), s, 0.0)))
        good = np.isfinite(intra)
        self.day0[name] += (good.sum(), (intra[good] < 0).sum(), intra[good].sum())

    def report(self, name: str, base: str, split_at: int) -> Dict[str, Any]:
        d0 = self.day0[name]
        out: Dict[str, Any] = {"same_day_open_to_close": {"n": int(d0[0]), "fell": _share(d0[1], d0[0]), "mean_pct": _pct(d0[2], d0[0])}}
        for k, h in enumerate(HORIZONS):
            n_all = int(self.n[name][k].sum())
            if not n_all:
                continue
            on = (self.n[name][k] > 0) & (self.n[base][k] > 0)
            diff = self.sum[name][k][on] / self.n[name][k][on] - self.sum[base][k][on] / self.n[base][k][on]
            where = np.flatnonzero(on)
            early, late = diff[where < split_at], diff[where >= split_at]
            cum = np.cumsum(self.hist[name][k])
            mid = int(np.searchsorted(cum, n_all / 2.0))
            w, bn = self.vol_n[name][k], self.vol_n[base][k]
            like = np.divide(self.vol_sum[base][k], bn, out=np.zeros(bn.shape), where=bn > 0)
            alike = self.sum[name][k][on] / self.n[name][k][on] - (w * like).sum(axis=0)[on] / w.sum(axis=0)[on]
            share = self.vol_fell[base][k] / np.maximum(1, bn.sum(axis=1))
            out[f"{h}d"] = {
                "fell_equally_volatile": round(100.0 * float((w.sum(axis=1) * share).sum()) / n_all, 1),
                "mean_vs_equally_volatile_pct": round(100.0 * float(alike.mean()), 3) if len(alike) else None,
                "t_vs_equally_volatile": _r(newey_west_t(alike, max(1, h))),
                "early_vs_equally_volatile_pct": _pct(alike[where < split_at].sum(), (where < split_at).sum()),
                "late_vs_equally_volatile_pct": _pct(alike[where >= split_at].sum(), (where >= split_at).sum()),
                "n": n_all, "days": int(on.sum()), "fell": _share(self.fell[name][k], n_all), "fell_any_stock": _share(self.fell[base][k], self.n[base][k].sum()),
                "below_spy": _share(self.under[name][k], n_all), "below_spy_any_stock": _share(self.under[base][k], self.n[base][k].sum()),
                "median_vs_spy_pct": round(100.0 * float(EDGES[min(mid, len(EDGES) - 1)]), 2),
                "mean_vs_other_stocks_pct": round(100.0 * float(diff.mean()), 3) if len(diff) else None,
                "event_mean_vs_spy_pct": round(100.0 * float(self.sum[name][k].sum()) / n_all, 3),
                "t": _r(newey_west_t(diff, max(1, h))), "early_pct": round(100.0 * float(early.mean()), 3) if len(early) else None,
                "late_pct": round(100.0 * float(late.mean()), 3) if len(late) else None,
                "size_of_move_vs_any_stock": round(float((self.move[name][k] / n_all) / (self.move[base][k] / max(1, self.n[base][k].sum()))), 2),
            }
        return out


def _share(a: float, n: float) -> Optional[float]:
    return round(100.0 * float(a) / float(n), 1) if n else None


def _pct(a: float, n: float) -> Optional[float]:
    return round(100.0 * float(a) / float(n), 3) if n else None


def _r(x: Optional[float]) -> Optional[float]:
    return None if x is None or not math.isfinite(x) else round(x, 2)


def supported(results: Dict[str, Dict[str, Any]], q: float = 0.10) -> None:
    """Marks a cell when it clears every registered bar: Benjamini-Hochberg over all cells, both halves the same sign, larger than the cost."""
    cells = [(name, h, c) for name, r in results.items() for h, c in r.items() if h.endswith("d") and isinstance(c, dict) and c.get("t") is not None]
    ranked = sorted(cells, key=lambda x: math.erfc(abs(x[2]["t"]) / math.sqrt(2)))
    cut = 0
    for i, (_, _, c) in enumerate(ranked, 1):
        if math.erfc(abs(c["t"]) / math.sqrt(2)) <= q * i / len(ranked):
            cut = i
    for i, (_, _, c) in enumerate(ranked, 1):
        m, e, late = c["mean_vs_other_stocks_pct"], c["early_pct"], c["late_pct"]
        c["supported"] = bool(i <= cut and c["days"] >= 100 and e is not None and late is not None and e * m > 0 and late * m > 0 and abs(m) > 100 * COST)


def one_ticker(tally: Tally, days: np.ndarray, o: np.ndarray, h: np.ndarray, lo: np.ndarray, c: np.ndarray, v: np.ndarray, spy: np.ndarray,
               extra: Dict[str, np.ndarray], news: Optional[np.ndarray], earnings: Optional[np.ndarray], first_news: int, drops: Dict[str, int],
               to_raw: Optional[np.ndarray] = None) -> None:
    """`days` are session numbers. `to_raw` turns each stored (split-adjusted) close into the price of that day; None applies no price floor. `extra` maps a pattern to the sessions it became known on; `news` and `earnings` are sessions with an 8-K."""
    n = len(c)
    if n < MIN_BARS + 2:
        return
    prev = np.concatenate([[np.nan], c[:-1]])
    dollars = np.concatenate([[0.0], np.cumsum(c * v)])
    adv = np.full(n, np.nan)
    adv[21:] = (dollars[21:n] - dollars[1:n - 20]) / 20.0           # the 20 bars before this one
    with np.errstate(all="ignore"):
        bad = ~np.isfinite(o) | (o <= 0) | (o > h * 1.001) | (o < lo * 0.999) | (o / prev > 4.0)
        split = looks_like_split(np.nan_to_num(o / prev, nan=1.0)) & (np.abs(o / prev - 1.0) > 0.25)
        stale = np.concatenate([[True], np.diff(days) > 5])          # back after a week without a print: its "gap" is not overnight
        usable = (adv >= MIN_ADV) & ~bad & ~split & ~stale & (np.arange(n) >= MIN_BARS)
        # The stored price is adjusted for LATER splits: a $0.50 stock that later did a 1-for-100 reverse split reads $50. The floor is on the day's own price.
        paid = prev * np.concatenate([[1.0], to_raw[:-1]]) if to_raw is not None else np.full(n, np.inf)
        ok = usable & (paid >= MIN_PRICE)
    drops["bad_bar"] += int((bad & (adv >= MIN_ADV)).sum())
    drops["split"] += int((split & (adv >= MIN_ADV)).sum())
    if not usable.any():
        return
    on_calendar = np.full(tally.T, np.nan)
    on_calendar[days] = c
    last_seen = np.maximum.accumulate(np.where(np.isfinite(on_calendar), np.arange(tally.T), -1))
    logret = np.diff(np.log(c), prepend=np.log(c[0]))
    sigma = np.full(n, np.nan)
    if n >= 60:
        sigma[59:] = sliding_window_view(logret, 60).std(axis=1, ddof=1)
    raw, mkt, scaled = (np.full((len(HORIZONS), n), np.nan) for _ in range(3))
    for k, hz in enumerate(HORIZONS):
        end = days + hz
        inside = end < tally.T
        at = last_seen[np.minimum(end, tally.T - 1)]                 # a stock that stopped trading earns its last price
        got = inside & (at > days)
        raw[k, got] = on_calendar[at[got]] / c[got] - 1.0
        mkt[k, got] = spy[end[got]] / spy[days[got]] - 1.0
        drops["no_later_price"] += int((ok & inside & ~got).sum())
        with np.errstate(all="ignore"):
            scaled[k] = np.abs(raw[k] - mkt[k]) / (sigma * math.sqrt(hz))
    intra = c / np.where(o > 0, o, np.nan) - 1.0
    large = adv >= LARGE_ADV
    before = np.concatenate([[np.nan], sigma[:-1]])
    vol = np.searchsorted(VOL_EDGES, np.where(np.isfinite(before), before, 0.0))

    # The stock page's "5-day swing" without its options part and its hand-set widening: 20 days of realised volatility, scaled to five sessions.
    if n >= 21:
        usual = np.full(n, np.nan)
        usual[20:] = sliding_window_view(logret[1:], 20).std(axis=1, ddof=1) * math.sqrt(5)
        i = np.flatnonzero(ok & np.isfinite(raw[HORIZONS.index(5)]) & (usual > 0))
        moved = raw[HORIZONS.index(5)][i] / usual[i]
        np.add.at(tally.swing, (vol[i], np.where(moved < -1, 1, np.where(moved > 1, 2, 0))), 1)
        np.add.at(tally.swing_size, (vol[i], np.searchsorted(SWING_EDGES, np.abs(moved))), 1)

    def one(label: str, m: np.ndarray) -> None:
        i = np.flatnonzero(m)
        if len(i):
            tally.add(label, days[i], raw[:, i], mkt[:, i], scaled[:, i], intra[i], vol[i])

    def put(name: str, mask: np.ndarray) -> None:
        one(name, mask & ok)
        one(f"{name} | large", mask & ok & large)

    # How much the adjusted-price floor used before (and by the stock model, at $3) lets the future in.
    one("any | no floor", usable)
    if to_raw is not None:
        for floor in (3.0, 5.0):
            one(f"floor ${floor:.0f}: passes only on the adjusted price", usable & (prev >= floor) & (paid < floor))
            one(f"floor ${floor:.0f}: passes only on the day's own price", usable & (prev < floor) & (paid >= floor))

    put("any", np.ones(n, dtype=bool))
    pats = price_patterns(o, h, lo, c, v)
    for name, mask in pats.items():
        put(name, mask)
    for name, mask in regimes(c, v).items():
        put(f"page trend: {name}", mask)
    for name, when in extra.items():
        m = np.zeros(n, dtype=bool)
        i = np.searchsorted(days, when)
        m[i[i < n]] = True
        put(name, m)
    covered = days >= first_news
    had = np.isin(days, news if news is not None else np.empty(0, dtype=int))
    earned = np.isin(days, earnings if earnings is not None else np.empty(0, dtype=int))
    with np.errstate(all="ignore"):
        gap, day = o / prev - 1.0, c / prev - 1.0
    for name, mask in (("gap_up 5%+", gap >= 0.05), ("gap_down 5%+", gap <= -0.05), ("day_up 8%+", day >= 0.08), ("day_down 8%+", day <= -0.08)):
        put(f"{name}, earnings filed", mask & covered & earned)
        put(f"{name}, other 8-K filed", mask & covered & had & ~earned)
        put(f"{name}, no 8-K", mask & covered & ~had)


def swing_report(tally: Tally) -> Dict[str, Any]:
    """How often a stock ended five sessions inside its usual five-day move, by its volatility, and the multiple that would have held 68% and 90%."""
    out: Dict[str, Any] = {}
    names = ["all"] + [f"daily volatility {a}" for a in ("under 1.5%", "1.5-2.5%", "2.5-3.5%", "3.5-5%", "5-8%", "over 8%")]
    for name, where in zip(names, [slice(None)] + [slice(g, g + 1) for g in range(len(VOL_EDGES) + 1)]):
        inside, below, above = (int(x) for x in tally.swing[where].sum(axis=0))
        n = inside + below + above
        if n:
            cum = np.cumsum(tally.swing_size[where].sum(axis=0))
            holds = {f"multiple_holding_{q}pct": round(float(SWING_EDGES[min(int(np.searchsorted(cum, n * q / 100)), len(SWING_EDGES) - 1)]), 2) for q in (68, 90)}
            out[name] = {"n": n, "inside": _share(inside, n), "below": _share(below, n), "above": _share(above, n), **holds}
    return out


def filing_kinds(rows: Sequence[Tuple[int, str]], first: int) -> Dict[str, np.ndarray]:
    """{pattern name: sessions} for each 8-K item, from (session, summary). An item other than earnings counts only on days without an earnings item, so
    that a results release does not stand in for the agreement or the resignation filed with it."""
    from shared.utils.filing_items import LABELS
    items: Dict[int, set] = defaultdict(set)
    for session, summary in rows:
        if session >= first:
            items[session] |= set(ITEM.findall(summary))
    out: Dict[str, set] = defaultdict(set)
    for session, found in items.items():
        for item in found & set(LABELS):
            if item == "2.02" or "2.02" not in found:
                out[f"8-K {item} {LABELS[item]}"].add(session)
    return {k: np.array(sorted(v), dtype=int) for k, v in out.items()}


def raw_factor(sessions_of: Sequence[date], splits: Sequence[Tuple[date, float]]) -> np.ndarray:
    """What to multiply a split-adjusted price by to get the price paid that day: the product of new/old shares over every later split."""
    out = np.ones(len(sessions_of))
    for ex, ratio in splits:
        out[[d < ex for d in sessions_of]] *= ratio
    return out


async def read_splits(start: date, end: date) -> Dict[str, List[Tuple[date, float]]]:
    """{ticker: [(ex-date, new shares per old share)]} from the vendor whose bars these are. Empty when it does not answer."""
    import aiohttp
    key = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID")
    secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET") or os.getenv("APCA_API_SECRET_KEY")
    if not key or not secret:
        return {}
    found: Dict[str, Dict[date, float]] = defaultdict(dict)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as http:
        for year in range(start.year, end.year + 1):
            params: Dict[str, Any] = {"types": "forward_split,reverse_split", "start": f"{year}-01-01", "end": str(min(end, date(year, 12, 31))), "limit": 1000}
            for _ in range(60):
                async with http.get(SPLITS_URL, params=params, headers={"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}) as resp:
                    if resp.status != 200:
                        raise SystemExit(f"split list refused: HTTP {resp.status}")
                    body = await resp.json()
                for rows in (body.get("corporate_actions") or {}).values():
                    for a in rows or []:
                        new, old, ex = a.get("new_rate"), a.get("old_rate"), a.get("ex_date")
                        if new and old and ex:
                            for sym in {a.get("symbol"), a.get("old_symbol"), a.get("new_symbol")} - {None, ""}:
                                found[str(sym).upper()][date.fromisoformat(ex[:10])] = float(new) / float(old)
                if not body.get("next_page_token"):
                    break
                params["page_token"] = body["next_page_token"]
                await asyncio.sleep(0.4)
    return {t: sorted(x.items()) for t, x in found.items()}


def filing_session(accepted: datetime, sessions: List[date], pos: Dict[date, int]) -> Optional[int]:
    """The first session whose close comes after the filing was accepted."""
    import bisect
    ny = accepted.astimezone(_NY)
    day = ny.date() if ny.hour < 16 else ny.date() + timedelta(days=1)
    i = bisect.bisect_left(sessions, day)
    return i if i < len(sessions) else None


MODEL_FLOOR, MODEL_ADV, MODEL_NAMES, MODEL_HORIZON = 3.0, 3e6, 1000, 21      # factor_model.MIN_PRICE, its dollar floor, TOP_LIQUID_NAMES, the monthly model


def model_floor(close: np.ndarray, dollars: np.ndarray, factor: np.ndarray, years: Sequence[int]) -> Dict[str, Any]:
    """[T, N] stored closes, 21-day mean dollar volume and the factor that turns a stored close into the price of that day. Builds the model's universe
    twice each day, with the floor on the stored close (as `factor_model.tradable` does) and on the price of that day, and compares what each holds."""
    T, n = close.shape
    last = np.full(n, np.nan, dtype=np.float32)
    held = np.empty_like(close)
    for i in range(T):
        last = np.where(np.isfinite(close[i]), close[i], last)
        held[i] = last                                              # a stock that stopped trading earns its last price
    keys = ("momentum, top tenth", "momentum, bottom tenth", "low volatility, top tenth", "high volatility, top tenth", "whole universe")
    series: Dict[str, List[Tuple[float, float]]] = {k: [] for k in keys}
    by_year: Dict[int, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
    after: Dict[str, List[float]] = {"only on the adjusted price": [], "only on the day's own price": []}

    def universe(ok: np.ndarray, dv: np.ndarray) -> np.ndarray:
        ok = ok & (dv >= MODEL_ADV)
        if ok.sum() > MODEL_NAMES:
            ok &= dv >= np.partition(dv[ok], -MODEL_NAMES)[-MODEL_NAMES]
        return ok

    for i in range(253, T - MODEL_HORIZON):
        c = close[i]
        with np.errstate(all="ignore"):
            dv = np.nan_to_num(dollars[i], nan=0.0)
            sets = universe(c >= MODEL_FLOOR, dv), universe(c * factor[i] >= MODEL_FLOOR, dv)
            fwd = np.minimum(held[i + MODEL_HORIZON] / c - 1.0, CAP)
            momentum = held[i - 21] / held[i - 252] - 1.0
            vol = np.nanstd(np.diff(np.log(close[i - 60:i + 1]), axis=0), axis=0)
        y = by_year[years[i]]
        y["days"] += 1
        y["names"] += int(sets[0].sum())
        for label, here, there in (("only on the adjusted price", 0, 1), ("only on the day's own price", 1, 0)):
            odd = sets[here] & ~sets[there] & ((c >= MODEL_FLOOR) != (c * factor[i] >= MODEL_FLOOR))
            y[label] += int(odd.sum())
            both = sets[0] & sets[1]
            if odd.any():
                after[label].append(float(np.nanmean(fwd[odd]) - np.nanmean(fwd[both])))
        pairs: Dict[str, List[float]] = defaultdict(list)
        for ok in sets:
            pairs["whole universe"].append(float(np.nanmean(fwd[ok])))
            for x, top, bottom in ((momentum, keys[0], keys[1]), (vol, keys[3], keys[2])):
                use = np.flatnonzero(ok & np.isfinite(x) & np.isfinite(fwd))
                order, k = use[np.argsort(x[use], kind="stable")], max(1, len(use) // 10)
                pairs[top].append(float(fwd[order[-k:]].mean()))
                pairs[bottom].append(float(fwd[order[:k]].mean()))
        for k, pair in pairs.items():
            series[k].append((pair[0], pair[1]))

    def compared(rows: List[Tuple[float, float]]) -> Dict[str, Any]:
        a = np.array(rows)
        gap = a[:, 0] - a[:, 1]
        return {"adjusted_pct": round(100 * a[:, 0].mean(), 3), "own_price_pct": round(100 * a[:, 1].mean(), 3), "difference_pct": round(100 * gap.mean(), 3),
                "t": _r(newey_west_t(gap, MODEL_HORIZON))}

    spread = [(t[0] - b[0], t[1] - b[1]) for t, b in zip(series[keys[0]], series[keys[1]])]
    calm = [(t[0] - b[0], t[1] - b[1]) for t, b in zip(series[keys[2]], series[keys[3]])]
    return {"by_year": {y: {k: round(v, 1) for k, v in r.items()} for y, r in sorted(by_year.items())},
            "after_21_sessions_vs_the_rest": {k: {"days": len(v), "mean_pct": round(100 * float(np.mean(v)), 3), "t": _r(newey_west_t(np.array(v), MODEL_HORIZON))}
                                              for k, v in after.items() if v},
            "mean_21_session_return": {**{k: compared(v) for k, v in series.items()}, "momentum, top less bottom": compared(spread),
                                       "volatility, low less high": compared(calm)}}


async def main() -> None:
    from shared.db import get_redis, get_timescale
    from shared.utils.asset_universe import load_asset_meta

    db = await get_timescale()

    async def read(sql: str, *args: Any) -> List[Any]:
        async with db._pool.acquire() as conn:
            async with conn.transaction(readonly=True):
                return await conn.fetch(sql, *args, timeout=600)

    redis = await get_redis()
    meta = await load_asset_meta(getattr(redis, "raw", redis))
    if len(meta) < 1000:
        raise SystemExit("asset list missing: funds cannot be left out")
    spy_rows = await read("SELECT day, close FROM daily_bars WHERE ticker = 'SPY' ORDER BY day")
    today = datetime.now(_NY).date()
    spy_rows = [r for r in spy_rows if r["day"] < today]
    sessions = [r["day"] for r in spy_rows]
    spy = np.array([float(r["close"]) for r in spy_rows])
    pos = {d: i for i, d in enumerate(sessions)}
    split_at = next(i for i, d in enumerate(sessions) if d >= SPLIT_DAY)
    names = [r["ticker"] for r in await read("SELECT ticker FROM daily_bars GROUP BY ticker HAVING count(*) >= $1 ORDER BY ticker", MIN_BARS + 2)]
    stocks = [t for t in names if t != "SPY" and meta.get(t, ["stock"])[0] == "stock"]
    gone = sum(1 for t in stocks if t not in meta)

    years = {int(r["y"]): int(r["n"]) for r in await read(
        "SELECT extract(year FROM occurred_at) AS y, count(*) AS n FROM signal_event_archive WHERE type = 'filing' "
        "AND summary ~ '[1-9][.][0-9]{2}:' GROUP BY 1")}
    full = sorted(y for y, n in years.items() if n >= 30_000)
    first_year = next((y for y in full if all(z in full for z in range(y, 2026))), None)
    first_news = next(i for i, d in enumerate(sessions) if d >= date(first_year, 1, 1)) if first_year else len(sessions)

    splits = await read_splits(sessions[0], today)
    split_years = defaultdict(int)
    for rows in splits.values():
        for ex, ratio in rows:
            split_years[f"{ex.year} {'reverse' if ratio < 1 else 'forward'}"] += 1
    print(f"splits for {len(splits)} tickers", file=sys.stderr, flush=True)
    if os.getenv("STUDY") == "model_floor":
        if not splits:
            raise SystemExit("no split list: the price of the day cannot be rebuilt")
        T = len(sessions)
        close, dollars = (np.full((T, len(stocks)), np.nan, dtype=np.float32) for _ in range(2))
        factor = np.ones((T, len(stocks)), dtype=np.float32)
        for k in range(0, len(stocks), BATCH):
            for r in await read("SELECT ticker, array_agg(day ORDER BY day) AS d, array_agg(close ORDER BY day) AS c, array_agg(volume ORDER BY day) AS v "
                                "FROM daily_bars WHERE ticker = ANY($1::text[]) AND close > 0 GROUP BY ticker", stocks[k:k + BATCH]):
                j = stocks.index(r["ticker"], k)
                keep = [i for i, d in enumerate(r["d"]) if d in pos]
                at = np.array([pos[r["d"][i]] for i in keep], dtype=int)
                price = np.array([float(r["c"][i]) for i in keep])
                traded = np.zeros(T + 1)
                traded[at + 1] = price * np.array([float(r["v"][i] or 0) for i in keep])
                total = np.cumsum(traded)
                close[at, j] = price
                bars_seen = np.zeros(T + 1)
                bars_seen[at + 1] = 1
                seen = np.cumsum(bars_seen)
                dollars[21:, j] = (total[22:] - total[1:-21]) / np.maximum(seen[22:] - seen[1:-21], 1)
                factor[:, j] = raw_factor(sessions, splits.get(r["ticker"], ()))
            await asyncio.sleep(PAUSE)
        found = await asyncio.to_thread(model_floor, close, dollars, factor, [d.year for d in sessions])
        print(json.dumps({"first_day": str(sessions[0]), "last_day": str(sessions[-1]), "stocks": len(stocks), "no_longer_listed": gone, **found}))
        await db.close()
        return
    by_filing = os.getenv("STUDY") == "filings"
    tally, drops = Tally(len(sessions)), defaultdict(int)
    began, used = time.monotonic(), 0
    for k in range(0, len(stocks), BATCH):
        chunk = stocks[k:k + BATCH]
        bars = await read("SELECT ticker, array_agg(day ORDER BY day) AS d, array_agg(open ORDER BY day) AS o, array_agg(high ORDER BY day) AS h, "
                          "array_agg(low ORDER BY day) AS l, array_agg(close ORDER BY day) AS c, array_agg(volume ORDER BY day) AS v "
                          "FROM daily_bars WHERE ticker = ANY($1::text[]) AND close > 0 GROUP BY ticker", chunk)
        shorts = defaultdict(list)
        for r in await read("SELECT ticker, settlement_date AS d, days_to_cover AS x FROM short_interest WHERE ticker = ANY($1::text[]) AND days_to_cover >= 5", chunk):
            shorts[r["ticker"]].append((r["d"], float(r["x"])))
        insiders = defaultdict(list)
        for r in await read("SELECT ticker, code, filed, traded, owner_cik, shares * price AS usd FROM insider_transactions WHERE ticker = ANY($1::text[]) "
                            "AND code IN ('P', 'S') AND NOT planned AND shares * price > 0", chunk):
            insiders[(r["ticker"], r["code"])].append((r["filed"], r["traded"], r["owner_cik"], float(r["usd"])))
        filed: Dict[str, set] = defaultdict(set)
        earned: Dict[str, set] = defaultdict(set)
        kinds: Dict[str, List[Tuple[int, str]]] = defaultdict(list)
        if first_year:
            for r in await read("SELECT primary_entity_id AS t, occurred_at AS at, summary, summary LIKE '%2.02:%' AS e FROM signal_event_archive WHERE type = 'filing' "
                                "AND summary ~ '[1-9][.][0-9]{2}:' AND primary_entity_id = ANY($1::text[]) AND occurred_at >= $2", chunk,
                                datetime(first_year - 1, 12, 25, tzinfo=_NY)):
                s = filing_session(r["at"], sessions, pos)
                if s is not None:
                    filed[r["t"]].add(s)
                    if by_filing:
                        kinds[r["t"]].append((s, r["summary"]))
                    if r["e"]:
                        earned[r["t"]].add(s)

        def work() -> int:
            done = 0
            for r in bars:
                t = r["ticker"]
                keep = [i for i, d in enumerate(r["d"]) if d in pos]
                if len(keep) < MIN_BARS + 2:
                    continue
                col = {x: np.array([float(r[x][i]) if r[x][i] is not None else np.nan for i in keep]) for x in "ohlcv"}
                days = np.array([pos[r["d"][i]] for i in keep])
                extra: Dict[str, np.ndarray] = filing_kinds(kinds[t], first_news)
                known = [(d + timedelta(days=13), x) for d, x in shorts[t]]       # FINRA publishes about seven business days after settlement
                for lowest, label in ((5.0, "days to cover 5+"), (10.0, "days to cover 10+")):
                    when = [_session_on(d, sessions) for d, x in known if x >= lowest]
                    extra[label] = np.array([w for w in when if w is not None], dtype=int)
                if by_filing:                       # the session after it takes effect: only then is the day before priced in new shares
                    when = [_session_on(ex + timedelta(days=1), sessions) for ex, ratio in splits.get(t, ()) if ratio < 1]
                    extra["reverse split"] = np.array([w for w in when if w is not None], dtype=int)
                for code, label in (("P", "insider cluster buying"), ("S", "insider cluster selling")):
                    when = [_session_on(d + timedelta(days=1), sessions) for d in clusters(insiders[(t, code)])]
                    extra[label] = np.array([w for w in when if w is not None], dtype=int)
                one_ticker(tally, days, col["o"], col["h"], col["l"], col["c"], np.nan_to_num(col["v"]), spy, extra,
                           np.array(sorted(filed[t]), dtype=int), np.array(sorted(earned[t]), dtype=int), first_news, drops,
                           raw_factor([r["d"][i] for i in keep], splits.get(t, ())) if splits else None)
                done += 1
            return done

        used += await asyncio.to_thread(work)
        if (k // BATCH) % 10 == 0:
            print(f"{k + len(chunk)}/{len(stocks)} tickers, {time.monotonic() - began:.0f}s", file=sys.stderr, flush=True)
        await asyncio.sleep(PAUSE)

    results = {name: tally.report(name, "any | large" if name.endswith("| large") else "any", split_at) for name in sorted(tally.n)
               if not by_filing or name.startswith(("8-K", "any", "reverse split"))}
    supported(results)
    print(json.dumps({"first_day": str(sessions[0]), "last_day": str(sessions[-1]), "sessions": len(sessions), "tickers": used, "no_longer_listed": gone,
                      "split_day": str(SPLIT_DAY), "splits_by_year": dict(sorted(split_years.items())), "filing_rows_by_year": years, "news_split_from": first_year, "dropped": dict(drops),
                      "seconds": round(time.monotonic() - began), "five_day_swing": swing_report(tally), "results": results}))
    await db.close()


def _session_on(day: date, sessions: List[date]) -> Optional[int]:
    import bisect
    i = bisect.bisect_left(sessions, day)
    return i if i < len(sessions) else None


if __name__ == "__main__":
    asyncio.run(main())
