"""
shared/utils/microstructure.py

Dual-mode microstructure state per symbol.

Tick mode (live quotes and trades from the Alpaca stream, shared/utils/live_focus.py rows): the size-weighted mid (called
"microprice" here; it is not Stoikov's 2018 estimator, which is fitted from book transitions) and
its skew inside the spread, order-flow imbalance (Cont, Kukanov & Stoikov 2014) z-scored over 1m / 5m / 15m
buckets, lit-sweep versus off-exchange (FINRA TRF, sub-penny) print segmentation, and iceberg replenishment levels.

Bar mode (1m or daily OHLCV, no quotes): Bulk Volume Classification VPIN (Easley, Lopez de Prado & O'Hara 2012),
the Corwin-Schultz (2012) high-low spread, and Yang-Zhang (2000) overnight-adjusted volatility.

`get_microstructure_state(symbol)` uses ticks while they are fresh and falls back to bars, so the answer upgrades by
itself when the quote and trade streams come up and degrades when they stop. It returns None when neither feed has
produced enough data: nothing is guessed. The thresholds below are uncalibrated defaults; the state is record-only
(reports/Almgren-Chriss and B1 coupling design - 21 Nov.md). One order path reads the quote and bar measures (owner, 29 Nov 2026): the
auto-trader's guard replays stored quotes through TickState and may cancel its own unfilled opening order (shared/utils/execution_policy.py).

Pure and in-memory: no I/O, no clocks except the `now` a caller passes.
"""
from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Mapping, Optional, Sequence, Tuple

TOXIC_SWEEP = "TOXIC_SWEEP"
MEAN_REVERTING_BOOK = "MEAN_REVERTING_BOOK"
ICEBERG_SUPPORT = "ICEBERG_SUPPORT"
ILLIQUID_WIDE = "ILLIQUID_WIDE"
NORMAL = "NORMAL"
REGIMES = (TOXIC_SWEEP, MEAN_REVERTING_BOOK, ICEBERG_SUPPORT, ILLIQUID_WIDE, NORMAL)

OFI_HORIZONS_SEC = (60, 300, 900)
OFI_HISTORY_BUCKETS = 60
OFI_MIN_BUCKETS = 10
TICK_FRESH_SEC = 300.0
WIDE_SPREAD_BPS = 50.0
TOXIC_OFI_Z = 2.0
TOXIC_SWEEP_SHARE = 0.5
TOXIC_VPIN = 0.7
ICEBERG_MIN_REFILLS = 3
ICEBERG_VOLUME_MULTIPLE = 2.0
MIN_BAR_WINDOW = 20
TRF_EXCHANGE = "D"          # FINRA TRF / ADF: off-exchange prints
SWEEP_CONDITION = "F"       # intermarket sweep order


def _ok(x: object) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def _phi(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


# -- tick mode ---------------------------------------------------------------------------------------------------------


def microprice(bid: float, ask: float, bid_size: float, ask_size: float) -> Optional[float]:
    """(V_b*P_a + V_a*P_b) / (V_a + V_b): the mid leaned toward the thinner side. None for a crossed or empty book."""
    if not (_ok(bid) and _ok(ask) and _ok(bid_size) and _ok(ask_size)):
        return None
    if bid <= 0 or ask <= 0 or ask < bid or bid_size < 0 or ask_size < 0 or bid_size + ask_size <= 0:
        return None
    return (bid_size * ask + ask_size * bid) / (bid_size + ask_size)


def microprice_skew(bid: float, ask: float, bid_size: float, ask_size: float) -> Optional[float]:
    """(microprice - mid) / half-spread, in [-1, 1]; positive when the book leans up. None on a locked book."""
    mp = microprice(bid, ask, bid_size, ask_size)
    if mp is None or ask <= bid:
        return None
    return (mp - 0.5 * (bid + ask)) / (0.5 * (ask - bid))


def ofi_event(prev: Tuple[float, float, float, float], cur: Tuple[float, float, float, float]) -> float:
    """One top-of-book order-flow-imbalance increment from (bid, bid_size, ask, ask_size) before and after."""
    pb0, qb0, pa0, qa0 = prev
    pb1, qb1, pa1, qa1 = cur
    e = 0.0
    if pb1 >= pb0:
        e += qb1
    if pb1 <= pb0:
        e -= qb0
    if pa1 <= pa0:
        e -= qa1
    if pa1 >= pa0:
        e += qa0
    return e


def is_sub_penny(price: float, tol: float = 1e-6) -> bool:
    cents = price * 100.0
    return abs(cents - round(cents)) > tol


def classify_print(price: float, exchange: Optional[str], conditions: Optional[Sequence[str]]) -> str:
    """'sweep' (lit intermarket sweep), 'offexchange_subpenny' (TRF print at a fractional-cent price, the retail
    internalizer signature), 'offexchange' (other TRF) or 'lit'."""
    ex = (exchange or "").upper()
    if ex == TRF_EXCHANGE:
        return "offexchange_subpenny" if is_sub_penny(price) else "offexchange"
    if conditions and SWEEP_CONDITION in {str(c).upper() for c in conditions}:
        return "sweep"
    return "lit"


@dataclass
class _OfiBuckets:
    horizon: int
    history: Deque[float] = field(default_factory=lambda: deque(maxlen=OFI_HISTORY_BUCKETS))
    bucket: Optional[int] = None
    current: float = 0.0

    def add(self, ts: float, e: float) -> None:
        b = int(ts // self.horizon)
        if self.bucket is None:
            self.bucket = b
        elif b != self.bucket:
            self.history.append(self.current)
            # a gap of empty buckets is real zero flow, but only the recent ones matter for a z-score
            for _ in range(min(b - self.bucket - 1, 3)):
                self.history.append(0.0)
            self.bucket, self.current = b, 0.0
        self.current += e

    def z(self) -> Optional[float]:
        if len(self.history) < OFI_MIN_BUCKETS:
            return None
        n = len(self.history)
        mean = sum(self.history) / n
        sd = math.sqrt(sum((x - mean) ** 2 for x in self.history) / (n - 1))
        if sd <= 0:
            return None
        return (self.current - mean) / sd


@dataclass
class _Level:
    max_shown: float = 0.0
    executed: float = 0.0       # all volume traded at this price while it was the touch
    consumed: float = 0.0       # volume traded since the last refill
    refills: int = 0
    last_shown: float = 0.0


class TickState:
    """Rolling tick-mode state for one symbol."""

    def __init__(self) -> None:
        self.last_quote: Optional[Tuple[float, float, float, float]] = None
        self.last_ts: Optional[float] = None
        self.ofi = {h: _OfiBuckets(h) for h in OFI_HORIZONS_SEC}
        self.prints: Deque[Tuple[float, str, float]] = deque(maxlen=500)     # (ts, class, size)
        self.bid_level = _Level()
        self.ask_level = _Level()
        self.bid_px: Optional[float] = None
        self.ask_px: Optional[float] = None
        self.icebergs: Dict[float, str] = {}                                  # price -> "bid" / "ask"

    def on_quote(self, ts: float, bid: float, bid_size: float, ask: float, ask_size: float) -> None:
        if not (_ok(ts) and _ok(bid) and _ok(ask) and bid > 0 and ask > 0 and ask >= bid):
            return
        bs = 0.0 if bid_size is None else bid_size
        asz = 0.0 if ask_size is None else ask_size
        if not (_ok(bs) and _ok(asz) and bs >= 0 and asz >= 0):
            return
        cur = (bid, bs, ask, asz)
        if self.last_quote is not None:
            e = ofi_event(self.last_quote, cur)
            for b in self.ofi.values():
                b.add(ts, e)
        self._levels(cur)
        self.last_quote, self.last_ts = cur, ts

    def _levels(self, cur: Tuple[float, float, float, float]) -> None:
        bid, bs, ask, asz = cur
        if self.bid_px != bid:
            self.bid_px, self.bid_level = bid, _Level()
        if self.ask_px != ask:
            self.ask_px, self.ask_level = ask, _Level()
        for lvl, shown, px, side in ((self.bid_level, bs, bid, "bid"), (self.ask_level, asz, ask, "ask")):
            # the shown size was traded through, yet the level is shown at full size again: a refill
            if lvl.last_shown > 0 and lvl.consumed >= lvl.last_shown and shown >= 0.9 * lvl.last_shown:
                lvl.refills += 1
                lvl.consumed = 0.0
            lvl.max_shown = max(lvl.max_shown, shown)
            lvl.last_shown = shown
            if lvl.refills >= ICEBERG_MIN_REFILLS and lvl.executed >= ICEBERG_VOLUME_MULTIPLE * lvl.max_shown > 0:
                self.icebergs[px] = side

    def on_trade(self, ts: float, price: float, size: float, exchange: Optional[str],
                 conditions: Optional[Sequence[str]]) -> None:
        if not (_ok(price) and _ok(size)) or price <= 0 or size < 0:
            return
        self.prints.append((ts, classify_print(price, exchange, conditions), size))
        if self.last_quote is not None:
            bid, _, ask, _ = self.last_quote
            if price <= bid:
                self.bid_level.executed += size
                self.bid_level.consumed += size
            elif price >= ask:
                self.ask_level.executed += size
                self.ask_level.consumed += size
        self.last_ts = ts if self.last_ts is None else max(self.last_ts, ts)

    def sweep_share(self, now: float, window: float = 300.0) -> Optional[float]:
        """Share of recent print volume that was lit-sweep, among prints in the window; None with no volume."""
        vol = sweep = 0.0
        for ts, cls, size in self.prints:
            if now - ts <= window:
                vol += size
                if cls == "sweep":
                    sweep += size
        return sweep / vol if vol > 0 else None

    def offexchange_share(self, now: float, window: float = 300.0) -> Optional[float]:
        vol = off = 0.0
        for ts, cls, size in self.prints:
            if now - ts <= window:
                vol += size
                if cls.startswith("offexchange"):
                    off += size
        return off / vol if vol > 0 else None


# -- bar mode ----------------------------------------------------------------------------------------------------------

Bar = Tuple[float, float, float, float, float]      # open, high, low, close, volume


def bvc_vpin(bars: Sequence[Bar]) -> Optional[float]:
    """Volume-synchronised probability of informed trading by bulk volume classification, per bar rather than per
    volume bucket: V_B = V * Phi((C-O)/sigma), sigma the standard deviation of (C-O) over the window.
    sum|V_B - V_S| / sum V, in [0, 1]. None under MIN_BAR_WINDOW bars, no volume or no variation."""
    rows = [b for b in bars if all(_ok(x) for x in b) and b[4] >= 0]
    if len(rows) < MIN_BAR_WINDOW:
        return None
    d = [b[3] - b[0] for b in rows]
    mean = sum(d) / len(d)
    sigma = math.sqrt(sum((x - mean) ** 2 for x in d) / (len(d) - 1))
    total = sum(b[4] for b in rows)
    if sigma <= 0 or total <= 0:
        return None
    imbalance = 0.0
    for (o, h, l, c, v), dp in zip(rows, d):
        vb = v * _phi(dp / sigma)
        imbalance += abs(vb - (v - vb))
    return imbalance / total


def bvc_direction(bars: Sequence[Bar]) -> Optional[float]:
    """Signed buy share minus sell share, sum(V_B - V_S) / sum V, over the same window; sign of the pressure."""
    rows = [b for b in bars if all(_ok(x) for x in b) and b[4] >= 0]
    if len(rows) < MIN_BAR_WINDOW:
        return None
    d = [b[3] - b[0] for b in rows]
    mean = sum(d) / len(d)
    sigma = math.sqrt(sum((x - mean) ** 2 for x in d) / (len(d) - 1))
    total = sum(b[4] for b in rows)
    if sigma <= 0 or total <= 0:
        return None
    return sum(v * (2.0 * _phi(dp / sigma) - 1.0) for (_, _, _, _, v), dp in zip(rows, d)) / total


def corwin_schultz(highs: Sequence[float], lows: Sequence[float]) -> Optional[float]:
    """Corwin-Schultz high-low effective spread as a fraction of price: the mean over consecutive bar pairs, negative
    pair estimates set to zero as in the paper. None under two usable bars."""
    k = 3.0 - 2.0 * math.sqrt(2.0)
    spreads: List[float] = []
    for i in range(1, min(len(highs), len(lows))):
        h0, l0, h1, l1 = highs[i - 1], lows[i - 1], highs[i], lows[i]
        if not all(_ok(x) and x > 0 for x in (h0, l0, h1, l1)) or h0 < l0 or h1 < l1:
            continue
        beta = math.log(h0 / l0) ** 2 + math.log(h1 / l1) ** 2
        gamma = math.log(max(h0, h1) / min(l0, l1)) ** 2
        alpha = (math.sqrt(2.0 * beta) - math.sqrt(beta)) / k - math.sqrt(gamma / k)
        ea = math.exp(alpha)
        spreads.append(max(0.0, 2.0 * (ea - 1.0) / (1.0 + ea)))
    return sum(spreads) / len(spreads) if spreads else None


def yang_zhang(opens: Sequence[float], highs: Sequence[float], lows: Sequence[float],
               closes: Sequence[float]) -> Optional[float]:
    """Yang-Zhang per-period volatility (not annualised): overnight, open-to-close and Rogers-Satchell parts.
    Needs the prior close, so n bars give n-1 estimates; None under 3 usable bars."""
    n_all = min(len(opens), len(highs), len(lows), len(closes))
    o_ret: List[float] = []
    c_ret: List[float] = []
    rs: List[float] = []
    for i in range(1, n_all):
        o, h, l, c, pc = opens[i], highs[i], lows[i], closes[i], closes[i - 1]
        if not all(_ok(x) and x > 0 for x in (o, h, l, c, pc)) or h < l:
            continue
        o_ret.append(math.log(o / pc))
        c_ret.append(math.log(c / o))
        rs.append(math.log(h / c) * math.log(h / o) + math.log(l / c) * math.log(l / o))
    n = len(o_ret)
    if n < 3:
        return None

    def var(xs: Sequence[float]) -> float:
        m = sum(xs) / len(xs)
        return sum((x - m) ** 2 for x in xs) / (len(xs) - 1)

    k = 0.34 / (1.34 + (n + 1.0) / (n - 1.0))
    v = var(o_ret) + k * var(c_ret) + (1.0 - k) * (sum(rs) / n)
    return math.sqrt(v) if v > 0 else None


# -- state -------------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class MicrostructureState:
    symbol: str
    regime: str
    mode: str                                   # "tick" or "bar"
    microprice_skew: Optional[float] = None
    ofi_z: Mapping[int, Optional[float]] = field(default_factory=dict)
    sweep_share: Optional[float] = None
    offexchange_share: Optional[float] = None
    iceberg_levels: Tuple[Tuple[float, str], ...] = ()
    spread_bps: Optional[float] = None
    vpin: Optional[float] = None
    sigma_yz: Optional[float] = None
    estimated_spread_bps: Optional[float] = None      # Corwin-Schultz from bars, whichever mode; spread_bps is the quoted one in tick mode

    def as_report(self) -> Dict[str, object]:
        """The one shape every caller reads. In tick mode the spread is the live quote; in bar mode it is the high-low estimate."""
        spread = self.spread_bps if self.mode == "tick" and self.spread_bps is not None else self.estimated_spread_bps
        return {"mode": self.mode, "ofi_z": {str(h): z for h, z in self.ofi_z.items()}, "vpin": self.vpin,
                "microprice_skew": self.microprice_skew, "estimated_spread_bps": spread, "yang_zhang_vol": self.sigma_yz,
                "iceberg_levels": [{"price": p, "side": side} for p, side in self.iceberg_levels], "toxicity_regime": self.regime}


def classify(*, mode: str, skew: Optional[float], ofi_z: Optional[float], sweep_share: Optional[float],
             icebergs: bool, spread_bps: Optional[float], vpin: Optional[float],
             direction: Optional[float]) -> str:
    """Regime from the features. Order: wide book, toxic flow, iceberg support, a book leaning against the flow."""
    if spread_bps is not None and spread_bps >= WIDE_SPREAD_BPS:
        return ILLIQUID_WIDE
    if mode == "tick":
        if ofi_z is not None and abs(ofi_z) >= TOXIC_OFI_Z and (sweep_share or 0.0) >= TOXIC_SWEEP_SHARE:
            return TOXIC_SWEEP
        if icebergs:
            return ICEBERG_SUPPORT
        if ofi_z is not None and skew is not None and abs(ofi_z) >= TOXIC_OFI_Z and ofi_z * skew < 0:
            return MEAN_REVERTING_BOOK
        return NORMAL
    if vpin is not None and vpin >= TOXIC_VPIN and direction is not None and direction != 0:
        return TOXIC_SWEEP
    return NORMAL


class _Registry:
    def __init__(self) -> None:
        self.ticks: Dict[str, TickState] = {}
        self.bars: Dict[str, List[Bar]] = {}
        self.daily: Dict[str, Tuple[List[float], List[float], List[float], List[float]]] = {}


_REG = _Registry()


def reset() -> None:
    global _REG
    _REG = _Registry()


def observe_quote(symbol: str, ts: float, bid: float, bid_size: float, ask: float, ask_size: float) -> None:
    _REG.ticks.setdefault(symbol.upper(), TickState()).on_quote(ts, bid, bid_size, ask, ask_size)


def observe_trade(symbol: str, ts: float, price: float, size: float, exchange: Optional[str] = None,
                  conditions: Optional[Sequence[str]] = None) -> None:
    _REG.ticks.setdefault(symbol.upper(), TickState()).on_trade(ts, price, size, exchange, conditions)


def observe_bars(symbol: str, bars: Sequence[Bar], daily: Optional[Sequence[Bar]] = None) -> None:
    """Replace the symbol's bar window (oldest first). `daily` feeds Yang-Zhang; without it the bars themselves do."""
    sym = symbol.upper()
    _REG.bars[sym] = list(bars)[-390:]
    src = list(daily if daily is not None else bars)
    _REG.daily[sym] = ([b[0] for b in src], [b[1] for b in src], [b[2] for b in src], [b[3] for b in src])


def _bar_features(sym: str) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    """(vpin, signed direction, Corwin-Schultz spread in bps, Yang-Zhang volatility) from the symbol's bars; None where bars cannot give it."""
    bars = _REG.bars.get(sym)
    if not bars:
        return None, None, None, None
    cs = corwin_schultz([b[1] for b in bars], [b[2] for b in bars])
    d = _REG.daily.get(sym)
    return bvc_vpin(bars), bvc_direction(bars), None if cs is None else cs * 1e4, yang_zhang(*d) if d else None


def get_microstructure_state(symbol: str, now: Optional[float] = None) -> Optional[MicrostructureState]:
    """Tick-mode state while the symbol's ticks are fresh (within TICK_FRESH_SEC of `now`, which defaults to the last
    tick), else bar-mode state, else None."""
    sym = symbol.upper()
    t = _REG.ticks.get(sym)
    if t is not None and t.last_quote is not None and t.last_ts is not None:
        ref = t.last_ts if now is None else now
        if ref - t.last_ts <= TICK_FRESH_SEC:
            bid, bs, ask, asz = t.last_quote
            skew = microprice_skew(bid, ask, bs, asz)
            mid = 0.5 * (bid + ask)
            spread_bps = (ask - bid) / mid * 1e4 if mid > 0 else None
            z = {h: b.z() for h, b in t.ofi.items()}
            share = t.sweep_share(ref)
            ice = tuple(sorted(t.icebergs.items()))
            regime = classify(mode="tick", skew=skew, ofi_z=z.get(300), sweep_share=share, icebergs=bool(ice),
                              spread_bps=spread_bps, vpin=None, direction=None)
            # Ticks add to the bar features; they do not replace them.
            vpin, _, cs_bps, yz = _bar_features(sym)
            return MicrostructureState(sym, regime, "tick", skew, z, share, t.offexchange_share(ref), ice, spread_bps, vpin, yz, cs_bps)
    vpin, direction, spread_bps, yz = _bar_features(sym)
    if vpin is None and spread_bps is None and yz is None:
        return None
    regime = classify(mode="bar", skew=None, ofi_z=None, sweep_share=None, icebergs=False,
                      spread_bps=spread_bps, vpin=vpin, direction=direction)
    return MicrostructureState(sym, regime, "bar", None, {}, None, None, (), spread_bps, vpin, yz, spread_bps)


__all__ = [
    "ICEBERG_SUPPORT", "ILLIQUID_WIDE", "MEAN_REVERTING_BOOK", "NORMAL", "REGIMES", "TOXIC_SWEEP",
    "MicrostructureState", "TickState", "bvc_direction", "bvc_vpin", "classify", "classify_print",
    "corwin_schultz", "get_microstructure_state", "is_sub_penny", "microprice", "microprice_skew", "observe_bars",
    "observe_quote", "observe_trade", "ofi_event", "reset", "yang_zhang",
]
