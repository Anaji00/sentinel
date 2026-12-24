"""
shared/utils/structural_flows.py

Flows that move prices for reasons other than news, computed from bars and the calendar alone (no quotes needed):

  * return decomposition: overnight ln(O_t / C_{t-1}) against intraday ln(C_t / O_t), and the intraday part by
    session window -- Open 09:30-10:00, Core 10:00-15:30, MOC 15:30-16:00 ET;
  * leveraged-ETF rebalance pressure at the close, dE = sum_k A_k * beta_k * (beta_k - 1) * r_k,t (Cheng & Madhavan
    2009), as dollars and as a share of the underlying's 20-day dollar volume;
  * ETF-versus-constituent NAV divergence and lead-lag for the sector ETFs;
  * the corporate buyback blackout flag, [T-30d, T+2d] around each earnings date T. Companies do not repurchase in
    the weeks before results, so a dislocation inside the window has lost its most likely natural buyer. The window
    is a convention, not a disclosed fact: the flag says "no buyer expected", never "no buyback".

Pure: bars and dates in, numbers and flags out; None where the inputs cannot support a figure.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from bisect import bisect_left, bisect_right
from datetime import date, datetime, time, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import numpy as np

SESSIONS: Tuple[Tuple[str, time, time], ...] = (
    ("open", time(9, 30), time(10, 0)),
    ("core", time(10, 0), time(15, 30)),
    ("moc", time(15, 30), time(16, 0)),
)
REBALANCE_START = time(15, 30)
REBALANCE_END = time(16, 0)
SECTOR_ETFS = ("SMH", "QQQ", "XLE", "XLF", "XLK", "XBI")
MIN_WEIGHT_COVERAGE = 0.6
BLACKOUT_DAYS_BEFORE = 30
BLACKOUT_DAYS_AFTER = 2
NPR_WINDOW_DAYS = 182
NPR_WINSOR = (1.0, 99.0)
MIN_SESSION_DAYS = 15           # of the last 21 sessions with bars inside a window, for its 21-session sum

Bar = Tuple[datetime, float, float, float, float, float]     # time (New York, naive or aware), o, h, l, c, volume


def _ok(x: object) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x) and x > 0


def _ln(a: float, b: float) -> Optional[float]:
    return math.log(a / b) if _ok(a) and _ok(b) else None


# -- return decomposition ------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Decomposition:
    overnight: Optional[float]
    intraday: Optional[float]
    sessions: Mapping[str, Optional[float]]


def overnight_intraday(prev_close: float, day_open: float, day_close: float) -> Tuple[Optional[float], Optional[float]]:
    """(ln(O_t/C_{t-1}), ln(C_t/O_t)); each None when a price is unusable. They sum to the close-to-close log return."""
    return _ln(day_open, prev_close), _ln(day_close, day_open)


def session_returns(bars: Sequence[Bar]) -> Dict[str, Optional[float]]:
    """Log return inside each session window from one day's minute bars, first open to last close within the window.
    A window with no bars is None, not zero."""
    out: Dict[str, Optional[float]] = {}
    for name, start, end in SESSIONS:
        rows = sorted((b for b in bars if start <= b[0].time() < end), key=lambda b: b[0])
        out[name] = _ln(rows[-1][4], rows[0][1]) if rows else None
    return out


def decompose(prev_close: float, bars: Sequence[Bar]) -> Optional[Decomposition]:
    """Overnight, intraday and per-session returns for one day. None without minute bars."""
    rows = sorted(bars, key=lambda b: b[0])
    if not rows:
        return None
    on, intra = overnight_intraday(prev_close, rows[0][1], rows[-1][4])
    return Decomposition(on, intra, session_returns(rows))


# -- leveraged-ETF rebalance ------------------------------------------------------------------------------------------


def rebalance_flow(funds: Iterable[Tuple[float, float, float]]) -> Optional[float]:
    """dE = sum A_k * beta_k * (beta_k - 1) * r_k in dollars, from (AUM, leverage beta, the underlying's return that
    day as a fraction). Positive means the funds must buy the underlying into the close, negative sell. Inverse funds
    carry a negative beta, and beta (beta - 1) is positive for them too: they buy after a rally. None without funds."""
    total, n = 0.0, 0
    for aum, beta, r in funds:
        if not all(isinstance(x, (int, float)) and math.isfinite(x) for x in (aum, beta, r)) or aum < 0:
            continue
        total += aum * beta * (beta - 1.0) * r
        n += 1
    return total if n else None


def rebalance_pressure(flow_usd: Optional[float], adv20_usd: Optional[float]) -> Optional[float]:
    """The flow as a fraction of the underlying's 20-day average dollar volume; None without a usable ADV."""
    if flow_usd is None or not _ok(adv20_usd):
        return None
    return flow_usd / adv20_usd


def in_rebalance_window(when: datetime) -> bool:
    return REBALANCE_START <= when.time() < REBALANCE_END


# -- ETF versus constituents ---------------------------------------------------------------------------------------------


def nav_return(weights: Mapping[str, float], returns: Mapping[str, float]) -> Optional[float]:
    """Weighted return of the constituents with a return, renormalised over the weight that is covered; None when
    under MIN_WEIGHT_COVERAGE of the ETF's weight has a return."""
    total = sum(w for w in weights.values() if w > 0)
    covered = [(w, returns[s]) for s, w in weights.items() if w > 0 and s in returns and math.isfinite(returns[s])]
    wsum = sum(w for w, _ in covered)
    if total <= 0 or wsum / total < MIN_WEIGHT_COVERAGE:
        return None
    return sum(w * r for w, r in covered) / wsum


def nav_divergence(etf_return: float, weights: Mapping[str, float], returns: Mapping[str, float]) -> Optional[float]:
    """ETF return minus the constituents' weighted return. Positive: the ETF ran ahead of its names (they are
    expected to catch up, or the ETF to give back)."""
    nav = nav_return(weights, returns)
    if nav is None or not math.isfinite(etf_return):
        return None
    return etf_return - nav


def lead_lag(etf: Sequence[float], nav: Sequence[float], max_lag: int = 3) -> Optional[Tuple[int, float]]:
    """(lag, correlation) with the strongest absolute correlation of etf[t] against nav[t - lag], lag in
    [-max_lag, max_lag]. Positive lag: the constituents lead the ETF. None under 20 aligned points."""
    n = min(len(etf), len(nav))
    if n < 20:
        return None
    best: Optional[Tuple[int, float]] = None
    for lag in range(-max_lag, max_lag + 1):
        xs = [etf[t] for t in range(n) if 0 <= t - lag < n]
        ys = [nav[t - lag] for t in range(n) if 0 <= t - lag < n]
        c = _corr(xs, ys)
        if c is not None and (best is None or abs(c) > abs(best[1])):
            best = (lag, c)
    return best


def _corr(xs: Sequence[float], ys: Sequence[float]) -> Optional[float]:
    n = len(xs)
    if n < 10:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / math.sqrt(sxx * syy)


# -- buyback blackout -----------------------------------------------------------------------------------------------------


def in_buyback_blackout(today: date, earnings_dates: Iterable[date]) -> bool:
    """True when today is inside [T-30d, T+2d] of any earnings date T."""
    for t in earnings_dates:
        if t - timedelta(days=BLACKOUT_DAYS_BEFORE) <= today <= t + timedelta(days=BLACKOUT_DAYS_AFTER):
            return True
    return False


def blackout_symbols(today: date, calendar: Iterable[Tuple[str, date]]) -> Dict[str, bool]:
    """Per-symbol blackout flag from (symbol, report date) pairs, the shape earnings_estimates.calendar_rows holds.
    Symbols that are not in the calendar are absent, not False: a missing calendar is not an open window."""
    dates: Dict[str, List[date]] = {}
    for sym, d in calendar:
        dates.setdefault(sym, []).append(d)
    return {s: in_buyback_blackout(today, ds) for s, ds in dates.items()}


# -- winsorized insider net purchase ratio ----------------------------------------------------------------------------


def winsorized_npr(trades: Sequence[Tuple[str, date, str, float]], grid: Sequence[date]) -> List[Tuple[str, date, float]]:
    """(ticker, day, ratio): (dollars bought - dollars sold) / their sum over NPR_WINDOW_DAYS of open-market Form 4 trades, each trade's dollars
    first clipped to the 1st and 99th percentiles of every trade in that day's window. Trades are (ticker, filing day, "P" or "S", dollars);
    planned sales are left out by the caller. Only filings dated BEFORE the day count: a Form 4 can be accepted until 10pm and still carry that
    date, after the close the day's value is read against. No trades in the window: no row."""
    rows = sorted((t for t in trades if t[2] in ("P", "S") and _ok(t[3])), key=lambda t: t[1])
    filed = [t[1] for t in rows]
    names = np.array([t[0] for t in rows], dtype=object)
    usd = np.array([t[3] for t in rows], dtype=float)
    sign = np.array([1.0 if t[2] == "P" else -1.0 for t in rows])
    out: List[Tuple[str, date, float]] = []
    for day in grid:
        lo, hi = bisect_right(filed, day - timedelta(days=NPR_WINDOW_DAYS)), bisect_left(filed, day)
        if hi <= lo:
            continue
        floor, cap = np.percentile(usd[lo:hi], NPR_WINSOR)
        clipped = np.clip(usd[lo:hi], floor, cap)
        net: Dict[str, float] = {}
        gross: Dict[str, float] = {}
        for name, amount, direction in zip(names[lo:hi], clipped, sign[lo:hi]):
            net[name] = net.get(name, 0.0) + direction * amount
            gross[name] = gross.get(name, 0.0) + amount
        out.extend((name, day, round(float(net[name] / total), 6)) for name, total in gross.items() if total > 0)
    return out


def blackout_asof(day: date, snapshots: Sequence[Tuple[date, str, date]]) -> Dict[str, bool]:
    """blackout_symbols from the earnings calendar as it stood on `day`: (snapshot day, ticker, report date) rows, using for each ticker only its
    latest snapshot taken on or before that day, so a date moved later is not known early. A ticker with no snapshot by then is absent."""
    latest: Dict[str, date] = {}
    for snap, ticker, _ in snapshots:
        if snap <= day and snap > latest.get(ticker, date.min):
            latest[ticker] = snap
    return blackout_symbols(day, [(t, report) for snap, t, report in snapshots if latest.get(t) == snap])


# -- 13F institutional ownership --------------------------------------------------------------------------------------

QUARTER_APART_DAYS = (80, 100)
MAX_OWNERSHIP = 1.5             # above this the share count and the holdings are on different bases (a split between their dates)
MAX_OWNERSHIP_CHANGE = 0.5


def _owned(shares: float, public: date, days: Sequence[date], counts: Sequence[Tuple[date, float]]) -> Optional[float]:
    """The part of the company held, by the share count latest filed by `public`; None when that is old, missing or on another basis."""
    k = bisect_right(days, public) - 1
    if k < 0 or (public - days[k]).days > 200 or counts[k][1] <= 0:
        return None
    fraction = shares / counts[k][1]
    return fraction if fraction <= MAX_OWNERSHIP else None


def ownership_levels(rows: Sequence[Tuple[date, str, int, float, int, date]],
                     shares_out: Mapping[str, Sequence[Tuple[date, float]]]) -> List[Tuple[str, date, float]]:
    """(ticker, public day, part of the company 13F filers hold), from the same inputs as ownership_changes."""
    out: List[Tuple[str, date, float]] = []
    for _, ticker, _, shares, _, public in rows:
        counts = sorted(shares_out.get(ticker) or [])
        level = _owned(shares, public, [d for d, _ in counts], counts)
        if level is not None:
            out.append((ticker, public, level))
    return out


def ownership_changes(rows: Sequence[Tuple[date, str, int, float, int, date]],
                      shares_out: Mapping[str, Sequence[Tuple[date, float]]]) -> List[Tuple[str, date, Optional[float], Optional[float]]]:
    """(ticker, public day, change in the share of the company 13F filers hold, change in the fraction of filers holding it) for each pair of
    consecutive quarters. Rows are (quarter end, ticker, holders, shares, filers, public day). shares_out is each company's reported share count
    as [(filing day, shares)], unadjusted like the holdings; each quarter uses the latest filed by its public day. A figure whose inputs are
    missing or on different bases is None."""
    by: Dict[str, List[Tuple[date, int, float, int, date]]] = {}
    for period, ticker, holders, shares, filers, public in rows:
        by.setdefault(ticker, []).append((period, holders, shares, filers, public))
    out: List[Tuple[str, date, Optional[float], Optional[float]]] = []
    for ticker, quarters in by.items():
        quarters.sort()
        counts = sorted(shares_out.get(ticker) or [])
        days = [d for d, _ in counts]
        for before, now in zip(quarters, quarters[1:]):
            if not QUARTER_APART_DAYS[0] <= (now[0] - before[0]).days <= QUARTER_APART_DAYS[1]:
                continue
            old, new = _owned(before[2], before[4], days, counts), _owned(now[2], now[4], days, counts)
            change = None if old is None or new is None or abs(new - old) > MAX_OWNERSHIP_CHANGE else new - old
            breadth = now[1] / now[3] - before[1] / before[3] if now[3] > 0 and before[3] > 0 else None
            out.append((ticker, now[4], change, breadth))
    return out


__all__ = [
    "ownership_changes", "ownership_levels", "NPR_WINDOW_DAYS", "blackout_asof", "winsorized_npr", "MIN_SESSION_DAYS", "BLACKOUT_DAYS_AFTER", "BLACKOUT_DAYS_BEFORE", "SECTOR_ETFS", "SESSIONS", "Decomposition", "blackout_symbols",
    "decompose", "in_buyback_blackout", "in_rebalance_window", "lead_lag", "nav_divergence", "nav_return",
    "overnight_intraday", "rebalance_flow", "rebalance_pressure", "session_returns",
]
