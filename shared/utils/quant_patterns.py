"""Pure arithmetic behind the five quant patterns (shared/patterns/quant_*.py, 5 December 2026). No I/O."""
from __future__ import annotations

from datetime import date
from statistics import median
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

from shared.utils import themes as th

QUIET_WINDOW, QUIET_YEAR = 10, 252
QUIET_PCT = 0.05
QUIET_MIN_RANGE = 0.01          # a range under 1% is usually a name pinned to a cash offer or a halted one, not a quiet stock
BORROW_PRIOR, BORROW_PRIOR_MIN = 20, 10
FEE_JUMP, FEE_FLOOR_PCT = 2.0, 5.0
AVAILABLE_FALL = 0.25
BETA_GAP, BETA_INTERVALS = 0.3, 21
DISPERSION_RETURN, DISPERSION_YEAR = 21, 252
DISPERSION_HIGH, DISPERSION_LOW = 0.90, 0.10
DISPERSION_KEPT = DISPERSION_YEAR + 130      # readings worked out: a year behind the newest, and room for a check that comes due months late
MIN_CROSS_SECTION = 300


def day_of(value: Any) -> date:
    return value if type(value) is date else date.fromisoformat(str(value)[:10])


def held_positions(fills: Sequence[Mapping[str, Any]]) -> Dict[str, float]:
    """Signed shares per name from recorded fills; names that net to nothing are dropped."""
    out: Dict[str, float] = {}
    for r in fills:
        q = float(r["filled_qty"] or 0.0)
        if q:
            out[r["symbol"]] = out.get(r["symbol"], 0.0) + (q if str(r["side"]).lower() == "buy" else -q)
    return {s: q for s, q in out.items() if abs(q) > 1e-3}


# ---------------------------------------------------------------- quiet before a move

def _series(closes: th.Closes, ticker: str, days: Sequence[date]) -> Optional[np.ndarray]:
    own = closes.get(ticker, {})
    if any(d not in own or not own[d] > 0 for d in days):
        return None
    return np.array([own[d] for d in days], dtype=float)


def quiet_reading(closes: th.Closes, ticker: str) -> Optional[Dict[str, float]]:
    """{range, rank}: the spread of the last 10 closes and the share of the previous 252 such spreads that were narrower. None without every close."""
    days = th.sessions_of(closes)[-(QUIET_YEAR + QUIET_WINDOW):]
    if len(days) < QUIET_YEAR + QUIET_WINDOW:
        return None
    px = _series(closes, ticker, days)
    if px is None:
        return None
    windows = np.lib.stride_tricks.sliding_window_view(px, QUIET_WINDOW)
    spread = windows.max(axis=1) / windows.min(axis=1) - 1.0
    return {"range": float(spread[-1]), "rank": float((spread[:-1] < spread[-1]).mean())}


def long_ratio(closes: th.Closes, ticker: str, days: Sequence[date], start: int, sessions: int) -> Optional[float]:
    """|move against the S&P 500 over `sessions` from days[start]| / the median such move over the previous year. A year's baseline, so a quiet
    spell just before does not by itself make the next move look large."""
    if start + sessions >= len(days) or start - QUIET_YEAR < 0:
        return None
    own, bench = closes.get(ticker, {}), closes.get(th.BENCH, {})

    def moved(i: int) -> Optional[float]:
        a, b = days[i], days[i + sessions]
        if not (own.get(a) and own.get(b) and bench.get(a) and bench.get(b)):
            return None
        return abs((own[b] / own[a] - 1.0) - (bench[b] / bench[a] - 1.0))

    now = moved(start)
    before = [m for m in (moved(i) for i in range(start - QUIET_YEAR, start - sessions + 1)) if m is not None]
    if now is None or len(before) < QUIET_YEAR // 2:
        return None
    usual = median(before)
    return now / usual if usual > 0 else None


# ---------------------------------------------------------------- borrow

def borrow_stress(history: Sequence[Tuple[date, Optional[float], Optional[float]]], upto: int) -> Optional[Dict[str, Any]]:
    """Whether the snapshot at `upto` is stressed against the (up to 20) before it: the fee at least doubled and at least 5% a year, or the shares
    available down by three quarters. `history` is (day, fee % a year, shares available), oldest first. None without 10 earlier snapshots."""
    before = history[max(0, upto - BORROW_PRIOR):upto]
    if len(before) < BORROW_PRIOR_MIN:
        return None
    _, fee, available = history[upto]
    fees = [f for _, f, _ in before if f is not None]
    shares = [a for _, _, a in before if a is not None]
    prior_fee = median(fees) if fees else None
    prior_available = median(shares) if shares else None
    jumped = fee is not None and prior_fee is not None and fee >= FEE_FLOOR_PCT and fee >= FEE_JUMP * prior_fee
    dried = available is not None and prior_available is not None and prior_available > 0 and available <= AVAILABLE_FALL * prior_available
    return {"stressed": bool(jumped or dried), "fee_jumped": bool(jumped), "supply_fell": bool(dried), "fee": fee, "prior_fee": prior_fee,
            "available": available, "prior_available": prior_available}


# ---------------------------------------------------------------- the book's beta

def realised_beta(account: Sequence[float], market: Sequence[float]) -> Optional[float]:
    if len(account) < BETA_INTERVALS or len(account) != len(market):
        return None
    a, m = np.array(account[-BETA_INTERVALS:]), np.array(market[-BETA_INTERVALS:])
    var = float(((m - m.mean()) ** 2).sum())
    return float(((a - a.mean()) * (m - m.mean())).sum() / var) if var > 0 else None


# ---------------------------------------------------------------- dispersion

def dispersion_series(closes: th.Closes) -> List[Tuple[date, float]]:
    """(session, standard deviation across names of their 21-session return). Sessions with fewer than 300 names are left out."""
    days = th.sessions_of(closes)
    names = [t for t in closes if t != th.BENCH]
    out: List[Tuple[date, float]] = []
    for i in range(max(DISPERSION_RETURN, len(days) - DISPERSION_KEPT), len(days)):
        a, b = days[i - DISPERSION_RETURN], days[i]
        moves = [closes[t][b] / closes[t][a] - 1.0 for t in names if closes[t].get(a) and closes[t].get(b)]
        if len(moves) >= MIN_CROSS_SECTION:
            out.append((b, float(np.std(np.clip(moves, -0.9, 2.0)))))
    return out


def dispersion_rank(series: Sequence[Tuple[date, float]], upto: int) -> Optional[float]:
    """The share of the previous year's readings below the one at `upto`; None without a full year before it."""
    if upto < DISPERSION_YEAR:
        return None
    return float(np.mean([v < series[upto][1] for _, v in series[upto - DISPERSION_YEAR:upto]]))
