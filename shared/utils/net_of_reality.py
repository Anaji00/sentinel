"""What the Alpaca paper account leaves out, as a second equity series beside `auto_trade_equity`. Pure; no I/O.

Net equity = recorded paper equity, minus accumulated short borrow, market impact and regulatory fees, plus accumulated dividends the paper
account did not book. Alpaca's paper-trading page says market impact and dividends are not simulated and lists borrow fees as not yet in paper.

- Borrow: |short notional| x yearly fee percent / 100 / 360, for each calendar day held (borrow_rates.fee_rate is a yearly percent). A short
  with no stored fee is NOT charged an assumed one: it is listed, so a day's charge is a floor whenever that list is not empty.
- Impact: only the market-impact part of the shortfall model. A paper fill is taken at a quote, so the spread is already in its price; charging
  the model's half-spread again would count it twice.
- Regulatory fees fall on sales only. Section 31: $20.60 per $1,000,000 from 4 April 2026 (SEC fee-rate advisory). FINRA Trading Activity Fee:
  $0.000195 a share, at most $9.79 a trade. FINRA filed to pause that fee for October-December 2026; whether it was approved is not verified, so
  charging it may overstate the drag by a few cents a day.
- Dividends are signed: a long held on the ex-date receives them and a short pays. They are a correction, not only a drag.
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.microstructure import yang_zhang
from shared.utils.trading_costs import shortfall_cost_bps

BORROW_DAY_BASIS = 360
SEC31_RATE = 20.60 / 1_000_000
TAF_PER_SHARE = 0.000195
TAF_MAX_PER_TRADE = 9.79


def _num(x: object) -> Optional[float]:
    if isinstance(x, bool) or not isinstance(x, (int, float)) or not math.isfinite(x):
        return None
    return float(x)


def borrow_accrual(short_usd: Mapping[str, float], fee_pct: Mapping[str, Optional[float]], days: int) -> Tuple[float, List[str]]:
    """(dollars owed for `days` calendar days, shorts with no usable fee). `short_usd` holds each short's absolute market value."""
    total, missing = 0.0, []
    for symbol, usd in short_usd.items():
        value, fee = _num(usd), _num(fee_pct.get(symbol))
        if value is None or value == 0:
            continue
        if fee is None or fee < 0:
            missing.append(symbol)
            continue
        total += abs(value) * fee / 100.0 / BORROW_DAY_BASIS * max(0, int(days))
    return total, sorted(missing)


def regulatory_fees(sells: Sequence[Tuple[float, float]]) -> float:
    """Fees on filled sales, each (shares, fill price). Short sales are sales too."""
    total = 0.0
    for qty, price in sells:
        q, p = _num(qty), _num(price)
        if q is None or p is None or q <= 0 or p <= 0:
            continue
        total += q * p * SEC31_RATE + min(q * TAF_PER_SHARE, TAF_MAX_PER_TRADE)
    return total


def impact_usd(orders: Sequence[Mapping[str, Any]]) -> Tuple[float, int]:
    """(dollars of market impact, orders with no estimate). Each order gives `usd` and `impact_bps` (None when the model lacked an input)."""
    total, unknown = 0.0, 0
    for o in orders:
        usd, bps = _num(o.get("usd")), _num(o.get("impact_bps"))
        if usd is None or bps is None:
            unknown += 1
            continue
        total += abs(usd) * max(0.0, bps) / 1e4
    return total, unknown


def dividend_cash(qty_on_ex_date: Mapping[str, float], dividend_per_share: Mapping[str, float]) -> float:
    """Signed cash the account would have had: positive for longs, negative for shorts."""
    total = 0.0
    for symbol, per_share in dividend_per_share.items():
        q, d = _num(qty_on_ex_date.get(symbol)), _num(per_share)
        if q is not None and d is not None and d >= 0:
            total += q * d
    return total


def _held(
    orders: Sequence[Mapping[str, Any]],
    through: Any,
    splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None,
    *,
    retroactive: bool = False,
) -> Dict[str, float]:
    """Signed shares from the filled orders of days up to and including `through`, adjusted for splits.

    When `retroactive=True`, applies every split after the fill date (even those after `through`) so
    share counts are on the same split-adjusted basis as `daily_bars.close` (ALPACA_BAR_ADJUSTMENT=all).
    """
    out: Dict[str, float] = {}
    for o in orders:
        if o["day"] <= through:
            qty = float(o["qty"])
            sym = o["symbol"]
            if splits:
                for ex_date, ratio in splits.get(sym, ()):
                    if ratio and float(ratio) > 0 and o["day"] < ex_date and (retroactive or ex_date <= through):
                        qty *= float(ratio)
            out[sym] = out.get(sym, 0.0) + (qty if o["side"] == "buy" else -qty)
    return {s: q for s, q in out.items() if abs(q) > 1e-6}


def _impact_bps(bars: Sequence[Tuple[Any, ...]], day: Any, usd: float) -> Optional[float]:
    """The model's market-impact term for an order sent on `day`, from the bars before it only."""
    prior = [b for b in bars if b[0] < day][-22:]
    if len(prior) < 4:
        return None
    sigma = yang_zhang([b[1] for b in prior], [b[2] for b in prior], [b[3] for b in prior], [b[4] for b in prior])
    last = prior[-20:]
    adv = sum(b[4] * b[5] for b in last) / len(last)
    return shortfall_cost_bps(0.0, sigma, usd, adv)


def build_days(equity_rows: Sequence[Tuple[Any, float]], orders: Sequence[Mapping[str, Any]], bars: Mapping[str, Sequence[Tuple[Any, ...]]],
               borrow: Mapping[str, Sequence[Tuple[Any, float]]],
               dividends: Optional[Sequence[Tuple[str, Any, float]]],
               splits: Optional[Mapping[str, Sequence[Tuple[Any, float]]]] = None) -> List[Dict[str, Any]]:
    """net_series input from the stored record. Positions are rebuilt from filled orders.

    The equity of a day is recorded before that day's orders, so the row for day d carries what accrued after the row before it (day p): borrow on
    the shorts held at p's close for the calendar days to d, the impact and fees of orders sent from p up to but not including d, and dividends
    with an ex-date after p up to d on what was held the evening before. Bars are (day, open, high, low, close, volume), oldest first; borrow is
    (day, yearly percent), oldest first. The first row carries nothing."""
    out: List[Dict[str, Any]] = []
    previous = None
    for day, equity in equity_rows:
        row: Dict[str, Any] = {"day": day, "equity": equity, "borrow": 0.0, "impact": 0.0, "fees": 0.0, "dividends": 0.0,
                               "shorts_without_fee": 0, "orders_without_impact": 0}
        if previous is not None:
            shorts: Dict[str, float] = {}
            unpriced = 0
            for symbol, qty in _held(orders, previous, splits=splits, retroactive=True).items():
                if qty >= 0:
                    continue
                close = next((b[4] for b in reversed(bars.get(symbol, ())) if b[0] <= previous), None)
                if close is None:
                    unpriced += 1
                    continue
                shorts[symbol] = abs(qty) * close
            fee_now = {s: next((f for d, f in reversed(borrow.get(s, ())) if d <= day), None) for s in shorts}
            row["borrow"], missing = borrow_accrual(shorts, fee_now, (day - previous).days)
            row["shorts_without_fee"] = len(missing) + unpriced
            sent = [o for o in orders if previous <= o["day"] < day]
            costed = [{"usd": o["qty"] * o["price"], "impact_bps": _impact_bps(bars.get(o["symbol"], ()), o["day"], o["qty"] * o["price"])}
                      for o in sent]
            row["impact"], row["orders_without_impact"] = impact_usd(costed)
            row["fees"] = regulatory_fees([(o["qty"], o["price"]) for o in sent if o["side"] == "sell"])
            if dividends is None:
                row["dividends"] = None
            else:
                total = 0.0
                for symbol, ex_date, per_share in dividends:
                    if previous < ex_date <= day:
                        before = _held([o for o in orders if o["day"] < ex_date], ex_date, splits=splits)
                        total += dividend_cash(before, {symbol: per_share})
                row["dividends"] = total
        else:
            if dividends is None:
                row["dividends"] = None
        out.append(row)
        previous = day
    return out


def net_series(days: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Oldest first. Each day gives `day`, `equity` (as recorded) and that day's `borrow`, `impact`, `fees` and `dividends` in dollars. A component
    that is None was not measured: it adds nothing, and every row from then on is marked incomplete and names it. So are rows with shorts that had
    no stored fee or orders the impact model could not estimate: those parts are floors. Each row also carries its own day's figures."""
    out: List[Dict[str, Any]] = []
    drag = credit = 0.0
    unmeasured: set = set()
    for row in days:
        for part in ("borrow", "impact", "fees", "dividends"):
            value = _num(row.get(part))
            if value is None:
                unmeasured.add(part)
            elif part == "dividends":
                credit += value
            else:
                drag += value
        if row.get("shorts_without_fee"):
            unmeasured.add("borrow_partial")
        if row.get("orders_without_impact"):
            unmeasured.add("impact_partial")
        equity = _num(row.get("equity"))
        out.append({**{k: row.get(k) for k in ("borrow", "impact", "fees", "dividends")},
                    "shorts_without_fee": int(row.get("shorts_without_fee") or 0),
                    "orders_without_impact": int(row.get("orders_without_impact") or 0),
                    "day": row.get("day"), "equity": equity, "net_equity": None if equity is None else equity - drag + credit,
                    "cum_drag": drag, "cum_dividends": credit, "complete": not unmeasured, "unmeasured": sorted(unmeasured)})
    return out


__all__ = ["BORROW_DAY_BASIS", "SEC31_RATE", "TAF_PER_SHARE", "TAF_MAX_PER_TRADE", "borrow_accrual", "dividend_cash", "impact_usd",
           "net_series", "regulatory_fees"]
