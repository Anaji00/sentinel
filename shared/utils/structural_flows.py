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
from datetime import date, datetime, time, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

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


__all__ = [
    "BLACKOUT_DAYS_AFTER", "BLACKOUT_DAYS_BEFORE", "SECTOR_ETFS", "SESSIONS", "Decomposition", "blackout_symbols",
    "decompose", "in_buyback_blackout", "in_rebalance_window", "lead_lag", "nav_divergence", "nav_return",
    "overnight_intraday", "rebalance_flow", "rebalance_pressure", "session_returns",
]
