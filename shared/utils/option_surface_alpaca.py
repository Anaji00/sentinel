"""Alpaca's free option data in the shape shared/utils/option_chain.summarize reads, with the implied volatility and Greeks computed here.

Why: the stored Cboe chains stop at 19 Nov 2026 (the source refuses requests) and the surface columns never held a value. Alpaca's free
options feed is INDICATIVE, not OPRA, and delayed: every figure built from it is an estimate. Open interest comes from the contracts
endpoint (the snapshot does not carry it); volatility is solved from the quote midpoint with Black-Scholes, no dividends, a flat rate, so
American early exercise and dividends are ignored. The dealer sign behind gamma exposure stays the assumption gex.py states.

A contract is priced only from a two-sided, uncrossed quote no older than MAX_QUOTE_AGE_DAYS whose spread is at most MAX_REL_SPREAD of
its mid. A contract without a usable price keeps its open interest and volume and has no Greeks: missing, never zero.

NOT wired to the database: storing it beside the Cboe history would join two different sources in one column, which is the owner's call.
Pure: no I/O.
"""
from __future__ import annotations

import math
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils import gex as gx
from shared.utils import option_iv as oiv
from shared.utils.option_chain import parse_contract

MAX_QUOTE_AGE_DAYS = 4               # a Friday close read on a long weekend
MAX_REL_SPREAD = 0.5
TARGET_DAYS = 30


def _num(x: Any) -> Optional[float]:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def quote_mid(quote: Optional[Mapping[str, Any]], now: datetime) -> Optional[float]:
    """The midpoint of Alpaca's latestQuote {bp, ap, t}, or None when it cannot be used."""
    if not quote:
        return None
    bid, ask = _num(quote.get("bp")), _num(quote.get("ap"))
    if bid is None or ask is None or bid <= 0 or ask < bid:
        return None
    try:
        at = datetime.fromisoformat(str(quote.get("t")).replace("Z", "+00:00"))
    except ValueError:
        return None
    if at.tzinfo is None or not 0 <= (now - at).total_seconds() <= MAX_QUOTE_AGE_DAYS * 86400:
        return None
    mid = 0.5 * (bid + ask)
    return mid if (ask - bid) / mid <= MAX_REL_SPREAD else None


def atm_iv30(points: Mapping[int, List[Tuple[float, float]]]) -> Optional[float]:
    """30-day at-the-money volatility from {days: [(delta, iv)]}: each expiry's mean of the call nearest +0.5 and the put nearest -0.5,
    interpolated in total variance between the expiries around 30 days. None unless both sides of 30 days are measured (or one is 30)."""
    atm: Dict[int, float] = {}
    for days, rows in points.items():
        picked = []
        for target in (0.5, -0.5):
            near = [(abs(d - target), iv) for d, iv in rows if abs(d - target) <= 0.15]
            if near:
                picked.append(min(near)[1])
        if days > 0 and len(picked) == 2:
            atm[days] = sum(picked) / 2.0
    if TARGET_DAYS in atm:
        return atm[TARGET_DAYS]
    below = max((d for d in atm if d < TARGET_DAYS), default=None)
    above = min((d for d in atm if d > TARGET_DAYS), default=None)
    if below is None or above is None:
        return None
    w = (TARGET_DAYS - below) / (above - below)
    variance = (1 - w) * atm[below] ** 2 * below + w * atm[above] ** 2 * above
    return math.sqrt(variance / TARGET_DAYS)


def build_chain(contracts: Iterable[Mapping[str, Any]], snapshots: Mapping[str, Mapping[str, Any]], spot: float, as_of: date,
                now: Optional[datetime] = None, rate: float = oiv.RISK_FREE) -> Tuple[Optional[Dict[str, Any]], Dict[str, int]]:
    """({'data': {...}} for option_chain.summarize, coverage counts). `contracts` are rows of /v2/options/contracts (symbol,
    open_interest); `snapshots` are /v1beta1/options/snapshots by symbol. None when the spot is unusable or nothing parses."""
    now = now or datetime.now(timezone.utc)
    counts = {"contracts": 0, "with_open_interest": 0, "with_usable_quote": 0, "with_iv": 0}
    if not (spot and math.isfinite(spot) and spot > 0):
        return None, counts
    options: List[Dict[str, Any]] = []
    points: Dict[int, List[Tuple[float, float]]] = {}
    for c in contracts:
        symbol = str(c.get("symbol") or "").upper()
        parsed = parse_contract(symbol)
        if parsed is None:
            continue
        expiry, right, strike = parsed
        days = (expiry - as_of).days
        if days <= 0:
            continue
        counts["contracts"] += 1
        oi = _num(c.get("open_interest"))
        counts["with_open_interest"] += oi is not None
        snap = snapshots.get(symbol) or {}
        row: Dict[str, Any] = {"option": symbol, "open_interest": oi, "volume": _num((snap.get("dailyBar") or {}).get("v")),
                               "iv": None, "delta": None, "gamma": None}
        mid = quote_mid(snap.get("latestQuote"), now)
        if mid is not None:
            counts["with_usable_quote"] += 1
            years = days / 365.0
            iv = oiv.implied_vol(mid, right, spot, strike, years, rate)
            if iv is not None:
                counts["with_iv"] += 1
                delta = oiv.bs_delta(right, spot, strike, years, rate, iv)
                row.update(iv=iv, delta=delta, gamma=gx.bs_gamma(spot, strike, years, iv, rate))
                points.setdefault(days, []).append((delta, iv))
        options.append(row)
    if not options:
        return None, counts
    iv30 = atm_iv30(points)
    # option_chain.summarize reads iv30 in percent, as Cboe publishes it.
    return {"data": {"current_price": spot, "iv30": None if iv30 is None else iv30 * 100.0, "options": options}}, counts


__all__ = ["MAX_QUOTE_AGE_DAYS", "MAX_REL_SPREAD", "atm_iv30", "build_chain", "quote_mid"]
