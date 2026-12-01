"""When and how the paper trader's orders go in. Pure: no I/O, no clock, and randomness only from the generator a caller passes.

The microstructure thresholds used here are uncalibrated (shared/utils/microstructure.py), and the free feed gives top-of-book quotes from one
venue (IEX) for at most the subscribed symbols, so every input may be missing. Missing never makes an order more aggressive or blocks it.
"""
from __future__ import annotations

import math
from datetime import time
from typing import List, Optional, Sequence, Tuple

from shared.utils import microstructure as ms

URGENT = "urgent"
ROUTINE = "routine"
OPEN_AT = time(9, 40)
REBALANCE_AFTER_DEFAULT = time(10, 15)
REBALANCE_LATEST = time(15, 45)        # keeps routine orders out of the closing-auction window

OFFSET_FLOOR = 0.0010
OFFSET_CAP = 0.0050                    # the flat offset used until now: adapting only ever tightens it
SPREAD_MULTIPLE = 1.5

CRUMBLE_SKEW = 0.5
CRUMBLE_OFI_Z = 2.0
CRUMBLE_VPIN = 0.7

GUARD_QUOTE_MAX_AGE_SEC = 60.0
GUARD_OFI_HORIZON_SEC = 300
VENUE_ALGORITHMS = ("VWAP", "TWAP")

SLICE_PARTICIPATION = 0.015
MAX_SLICES = 8


def rebalance_after(raw: Optional[str]) -> time:
    """AUTO_TRADE_REBALANCE_AFTER as HH:MM New York time. Unset or unreadable gives the default; the result stays inside OPEN_AT..REBALANCE_LATEST."""
    try:
        hour, minute = (int(x) for x in str(raw).strip().split(":"))
        wanted = time(hour, minute)
    except (ValueError, TypeError):
        return REBALANCE_AFTER_DEFAULT
    return min(REBALANCE_LATEST, max(OPEN_AT, wanted))


def urgency(plan_reason: str, vetoed: bool) -> str:
    """Risk-off cuts and the closing half of a flip go early; everything else waits for the spread to settle. A veto only ever hurries an order
    that reduces the position."""
    if plan_reason == "flip-close":
        return URGENT
    if vetoed and plan_reason in ("close", "trim"):
        return URGENT
    return ROUTINE


def adaptive_offset(spread_bps: Optional[float]) -> float:
    """The marketable limit's distance from the reference price, as a fraction: a multiple of the quoted spread inside [floor, cap]."""
    if spread_bps is None or not math.isfinite(spread_bps) or spread_bps < 0:
        return OFFSET_CAP
    return min(OFFSET_CAP, max(OFFSET_FLOOR, SPREAD_MULTIPLE * spread_bps / 1e4))


def crumbling_quote(side: str, skew: Optional[float], ofi_z: Optional[float], vpin: Optional[float] = None,
                    vpin_direction: Optional[float] = None) -> bool:
    """True when a PASSIVE order would rest on a quote that looks about to give way: for a buy the book leans down and either order-flow imbalance
    or bulk-classified flow is strongly selling; mirrored for a sell. The trader's limits are marketable, so one rests only once the price has
    moved past it."""
    sign = 1.0 if side.lower() == "buy" else -1.0
    if skew is None or sign * skew > -CRUMBLE_SKEW:
        return False
    flow_against = ofi_z is not None and sign * ofi_z <= -CRUMBLE_OFI_Z
    informed_against = vpin is not None and vpin >= CRUMBLE_VPIN and vpin_direction is not None and sign * vpin_direction < 0
    return flow_against or informed_against


def quote_guard(side: str, quotes: Sequence[Tuple[float, float, float, float, float]], bars: Sequence[ms.Bar], now: float) -> Optional[bool]:
    """crumbling_quote read from stored rows: quotes are (epoch, bid, bid size, ask, ask size), bars 1-minute OHLCV, both oldest first.
    None when the newest quote is older than GUARD_QUOTE_MAX_AGE_SEC or there is none: unmeasured, and nothing is done on it."""
    state = ms.TickState()
    for ts, bid, bid_size, ask, ask_size in quotes:
        state.on_quote(ts, bid, bid_size, ask, ask_size)
    if state.last_quote is None or state.last_ts is None or not 0.0 <= now - state.last_ts <= GUARD_QUOTE_MAX_AGE_SEC:
        return None
    bid, bid_size, ask, ask_size = state.last_quote
    return crumbling_quote(side, ms.microprice_skew(bid, ask, bid_size, ask_size), state.ofi[GUARD_OFI_HORIZON_SEC].z(),
                           ms.bvc_vpin(bars), ms.bvc_direction(bars))


def venue_algorithm(raw: Optional[str]) -> Optional[str]:
    """AUTO_TRADE_ALGO as VWAP or TWAP; anything else is none."""
    name = str(raw or "").strip().upper()
    return name if name in VENUE_ALGORITHMS else None


def slice_count(order_usd: float, five_min_dollar_volume: Optional[float]) -> int:
    """1 unless the order is over SLICE_PARTICIPATION of five minutes' dollar volume; then enough slices to bring each under it, up to MAX_SLICES."""
    if not five_min_dollar_volume or five_min_dollar_volume <= 0 or not math.isfinite(order_usd) or order_usd <= 0:
        return 1
    limit = SLICE_PARTICIPATION * five_min_dollar_volume
    return 1 if order_usd <= limit else min(MAX_SLICES, int(math.ceil(order_usd / limit)))


def slice_quantities(qty: float, n: int, rng, whole: bool, sigma: float = 0.35, decimals: int = 6) -> List[float]:
    """`qty` split into at most `n` positive lots with log-normal weights; the lots add up to `qty` exactly. Whole-share orders stay whole."""
    if qty <= 0 or n <= 1:
        return [qty] if qty > 0 else []
    unit = 1.0 if whole else 10.0 ** -decimals
    units = int(round(qty / unit))
    n = min(n, units)
    if n <= 1:
        return [qty]
    weights = [rng.lognormvariate(0.0, sigma) for _ in range(n)]
    spare = units - n                                            # every lot gets one unit, the rest follow the weights
    shares = [spare * w / sum(weights) for w in weights]
    lots = [1 + int(s) for s in shares]
    leftovers = sorted(range(n), key=lambda i: shares[i] - int(shares[i]), reverse=True)
    for i in leftovers[:units - sum(lots)]:
        lots[i] += 1
    return [float(x) if whole else round(x * unit, decimals) for x in lots]


def inter_arrival_seconds(n: int, mean_sec: float, rng, longest: float = 4.0) -> List[float]:
    """The waits between `n` slices: exponential (a Poisson process), each capped at `longest` times the mean."""
    if n <= 1 or mean_sec <= 0:
        return []
    return [min(longest * mean_sec, rng.expovariate(1.0 / mean_sec)) for _ in range(n - 1)]


def split_by_urgency(plans: Sequence[object], vetoed: Sequence[str]) -> Tuple[List[object], List[object]]:
    """(urgent, routine), each keeping the order the plans came in. A flip's opening half stays routine behind its urgent close."""
    names = {s.upper() for s in vetoed}
    urgent, routine = [], []
    for p in plans:
        (urgent if urgency(p.reason, str(p.symbol).upper() in names) == URGENT else routine).append(p)
    return urgent, routine


__all__ = ["URGENT", "ROUTINE", "OPEN_AT", "REBALANCE_AFTER_DEFAULT", "REBALANCE_LATEST", "OFFSET_FLOOR", "OFFSET_CAP", "SLICE_PARTICIPATION",
           "MAX_SLICES", "adaptive_offset", "crumbling_quote", "inter_arrival_seconds", "rebalance_after", "slice_count", "slice_quantities",
           "quote_guard", "split_by_urgency", "urgency", "venue_algorithm"]
