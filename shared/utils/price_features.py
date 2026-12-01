"""
shared/utils/price_features.py

Price, behaviour and borrow-cost features for the stock model's trials, computed over a [sessions, names] panel of adjusted daily bars.

Every value for session i uses rows 0..i only, so reading it after that session's close is point in time. The bars are back-adjusted (splits and
dividends, shared by the whole series), and every price figure here is a ratio of prices from one series, so a later adjustment leaves it unchanged.
Dollar volume (amihud_21, and market caps built by callers) multiplies an adjusted price by a volume, which a later dividend moves slightly.

A value that its window cannot support is NaN, never zero. Pure and CPU-bound: callers run it in a worker thread.
"""
from __future__ import annotations

from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

YEAR = 252
SKIP = 21                      # the month left out of 12-1 momentum
MONTH = 21
MIN_YEAR_BARS = 200
MIN_FORMATION_DAYS = 180       # of the 231 sessions from t-252 to t-21
MIN_MONTH_DAYS = 15
MIN_INDUSTRY_PEERS = 5         # counting the stock itself
AMIHUD_SCALE = 1e6             # |return| per million dollars traded
BORROW_WINDOW = 21
BORROW_MIN_DAYS = 15
BORROW_VELOCITY_DAYS = 5

PRICE_FEATURES = ("high52_ratio", "fip_id_252", "max_ret_21", "mom_x_max", "imom_12_1", "mom_vol_atten", "amihud_21", "ret_overnight_21",
                  "ret_intraday_21")


def simple_returns(close: np.ndarray) -> np.ndarray:
    """close[t] / close[t-1] - 1; NaN where either close is missing."""
    out = np.full(close.shape, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        out[1:] = close[1:] / close[:-1] - 1.0
    out[~np.isfinite(out)] = np.nan
    return out


def industry_returns(returns: np.ndarray, groups: Sequence[Optional[int]]) -> np.ndarray:
    """Each name's industry return that day leaving itself out: the equal-weighted mean of the other names in its SIC group. NaN with fewer than
    MIN_INDUSTRY_PEERS priced names in the group, or no group."""
    out = np.full(returns.shape, np.nan)
    members: Dict[int, List[int]] = {}
    for j, g in enumerate(groups):
        if g is not None:
            members.setdefault(int(g), []).append(j)
    for cols in members.values():
        if len(cols) < MIN_INDUSTRY_PEERS:
            continue
        block = returns[:, cols]
        priced = np.isfinite(block)
        total = np.where(priced, block, 0.0).sum(axis=1, keepdims=True)
        count = priced.sum(axis=1, keepdims=True)
        with np.errstate(divide="ignore", invalid="ignore"):
            others = (total - np.where(priced, block, 0.0)) / (count - priced)
        others[~np.broadcast_to(count >= MIN_INDUSTRY_PEERS, block.shape)] = np.nan
        out[:, cols] = others
    return out


def residual_sum(y: np.ndarray, market: np.ndarray, industry: np.ndarray) -> np.ndarray:
    """Per column: the sum over the window of y - b_m * market - b_i * industry, betas from least squares with an intercept on the same window.
    The intercept stays in the sum: it is the stock's own drift, which is what idiosyncratic momentum measures."""
    m = np.broadcast_to(market[:, None], y.shape)
    ok = np.isfinite(y) & np.isfinite(m) & np.isfinite(industry)
    n = ok.sum(axis=0)
    y0, m0, i0 = (np.where(ok, a, 0.0) for a in (y, m, industry))
    with np.errstate(divide="ignore", invalid="ignore"):
        ym, mm, im = y0.sum(0) / n, m0.sum(0) / n, i0.sum(0) / n
    yc, mc, ic = ((a - mean) * ok for a, mean in ((y0, ym), (m0, mm), (i0, im)))
    smm, sii, smi = (mc * mc).sum(0), (ic * ic).sum(0), (mc * ic).sum(0)
    smy, siy = (mc * yc).sum(0), (ic * yc).sum(0)
    det = smm * sii - smi * smi
    with np.errstate(divide="ignore", invalid="ignore"):
        bm = (sii * smy - smi * siy) / det
        bi = (smm * siy - smi * smy) / det
    out = y0.sum(0) - bm * m0.sum(0) - bi * i0.sum(0)
    out[(n < MIN_FORMATION_DAYS) | ~(det > 1e-12 * smm * sii) | ~np.isfinite(out)] = np.nan
    return out


def _window_stat(block: np.ndarray, fn, minimum: int) -> np.ndarray:
    """fn over each column's finite values, NaN with fewer than `minimum` of them."""
    count = np.isfinite(block).sum(axis=0)
    out = np.full(block.shape[1], np.nan)
    good = count >= minimum
    if good.any():
        out[good] = fn(block[:, good])
    return out


def day_features(i: int, o: np.ndarray, h: np.ndarray, c: np.ndarray, v: np.ndarray, r: np.ndarray, market: np.ndarray,
                 industry: np.ndarray) -> Dict[str, np.ndarray]:
    """Every PRICE_FEATURES column for session i, from rows up to i. A name without a close that day has no values."""
    n = c.shape[1]
    out = {name: np.full(n, np.nan) for name in PRICE_FEATURES}
    live = np.isfinite(c[i])
    month = slice(max(0, i - MONTH + 1), i + 1)
    out["max_ret_21"] = _window_stat(r[month], lambda b: np.nanmax(b, axis=0), MIN_MONTH_DAYS)
    with np.errstate(divide="ignore", invalid="ignore"):
        illiq = np.abs(r[month]) / (c[month] * v[month])
        illiq[~np.isfinite(illiq)] = np.nan
        sessions = np.arange(month.start, i + 1)
        prior = np.where((sessions > 0)[:, None], c[sessions - 1], np.nan)       # the close of the session before each one
        overnight = np.log(o[month] / prior)
        intraday = np.log(c[month] / o[month])
    overnight[~np.isfinite(overnight)] = np.nan
    intraday[~np.isfinite(intraday)] = np.nan
    out["amihud_21"] = _window_stat(illiq, lambda b: np.nanmean(b, axis=0) * AMIHUD_SCALE, MIN_MONTH_DAYS)
    out["ret_overnight_21"] = _window_stat(overnight, lambda b: np.nansum(b, axis=0), MIN_MONTH_DAYS)
    out["ret_intraday_21"] = _window_stat(intraday, lambda b: np.nansum(b, axis=0), MIN_MONTH_DAYS)
    if i >= YEAR - 1:
        year = slice(i - YEAR + 1, i + 1)
        peak = _window_stat(h[year], lambda b: np.nanmax(b, axis=0), MIN_YEAR_BARS)
        with np.errstate(divide="ignore", invalid="ignore"):
            out["high52_ratio"] = c[i] / peak
    if i >= YEAR:
        formation = slice(i - YEAR + 1, i - SKIP + 1)            # returns from t-252 to t-21
        block = r[formation]
        with np.errstate(divide="ignore", invalid="ignore"):
            mom = c[i - SKIP] / c[i - YEAR] - 1.0
        count = np.isfinite(block).sum(axis=0)
        mom[(count < MIN_FORMATION_DAYS) | ~np.isfinite(mom)] = np.nan
        with np.errstate(divide="ignore", invalid="ignore"):
            neg = (block < 0).sum(axis=0) / count
            pos = (block > 0).sum(axis=0) / count
        out["fip_id_252"] = np.sign(mom) * (neg - pos)
        out["mom_x_max"] = mom * out["max_ret_21"]
        out["imom_12_1"] = residual_sum(block, market[formation], industry[formation])
        short = _window_stat(r[month], lambda b: np.nanstd(b, axis=0, ddof=1), MIN_MONTH_DAYS)
        long_run = _window_stat(r[i - YEAR + 1:i + 1], lambda b: np.nanstd(b, axis=0, ddof=1), MIN_YEAR_BARS)
        with np.errstate(divide="ignore", invalid="ignore"):
            scale = np.where(short / long_run > 1.0, long_run / short, 1.0)
        scale[~np.isfinite(short) | ~np.isfinite(long_run)] = np.nan
        out["mom_vol_atten"] = mom * scale
    for values in out.values():
        values[~live | ~np.isfinite(values)] = np.nan
    return out


def borrow_features(days: Sequence[date], fees: Sequence[float], on: date, max_age_days: int = 7) -> Dict[str, float]:
    """From one stock's daily borrow-fee snapshots (oldest first), as of `on`: the 21-snapshot mean level, how far today's fee is from it in
    standard deviations, and how unusual its 5-snapshot change is. Only snapshots dated on or before `on`. {} when the window is thin or stale;
    a z-score is left out when the fee has not moved, since it has no scale."""
    upto = [(d, float(f)) for d, f in zip(days, fees) if d <= on and f is not None and np.isfinite(f)]
    if len(upto) < BORROW_MIN_DAYS or (on - upto[-1][0]).days > max_age_days:
        return {}
    window = np.array([f for _, f in upto[-BORROW_WINDOW:]])
    out = {"borrow_fee_21": float(window.mean())}
    sd = float(window.std(ddof=1))
    if sd > 1e-9:
        out["borrow_fee_z_21"] = float((window[-1] - window.mean()) / sd)
    steps = np.diff(window)
    step_sd = float(steps.std(ddof=1)) if len(steps) > 1 else 0.0
    if step_sd > 1e-9 and len(window) > BORROW_VELOCITY_DAYS:
        out["borrow_fee_vel_z_21"] = float((window[-1] - window[-1 - BORROW_VELOCITY_DAYS]) / (step_sd * np.sqrt(BORROW_VELOCITY_DAYS)))
    return out


def feature_rows(dates: Sequence[date], tickers: Sequence[str], grid: Sequence[int], panels: Mapping[str, np.ndarray], eligible: np.ndarray,
                 spy: str, groups: Sequence[Optional[int]]) -> List[Tuple[str, date, str, float]]:
    """(ticker, day, feature, value) for each grid session and each eligible name. `panels` holds open, high, close and volume as [T, N];
    `eligible` is a [T, N] mask of names large enough that day. SPY must be a column: it is the market in imom_12_1, and no value is written for it
    unless it is eligible itself."""
    o, h, c, v = (np.asarray(panels[k], dtype=np.float64) for k in ("open", "high", "close", "volume"))
    r = simple_returns(c)
    market = r[:, list(tickers).index(spy)]
    industry = industry_returns(r, groups)
    out: List[Tuple[str, date, str, float]] = []
    for i in grid:
        cols = day_features(i, o, h, c, v, r, market, industry)
        for name, values in cols.items():
            for j in np.flatnonzero(eligible[i] & np.isfinite(values)):
                out.append((tickers[j], dates[i], name, round(float(values[j]), 12)))      # amihud_21 is of order 1e-4
    return out


__all__ = ["BORROW_MIN_DAYS", "BORROW_WINDOW", "PRICE_FEATURES", "borrow_features", "day_features", "feature_rows", "industry_returns",
           "residual_sum", "simple_returns"]
