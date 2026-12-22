"""The trader's order planning as one pure function, for replays: the same steps, in the same order, that AutoTrader.run_once takes between
reading the account and sending. The live trader does not call it, so tests/test_order_replay.py runs the real run_once beside it on seeded
cases and requires identical orders. If the trader changes and this does not, that test fails.

It starts where the trader's guards have passed: it does not decide whether to trade today (halts, stale scores, unreadable positions, market
hours), rebuild or freeze the book, find vetoes or choose which size-unknown names to keep. Those are inputs. It sends nothing.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Set

from shared.utils import auto_trade as at


@dataclass(frozen=True)
class Held:
    symbol: str
    qty: float
    current_price: float
    market_value: float


@dataclass(frozen=True)
class DayPlan:
    plans: List[at.Plan]
    skipped_unshortable: List[str]      # names whose new or larger short was not planned
    weights: Dict[str, float]
    target: Dict[str, float]
    equity: float


def plan_day(*, book: Mapping[str, Any], allowed: Set[str], positions: List[Held], managed: Set[str], portfolio_value: float,
             closes: Mapping[str, float], vetoes: Mapping[str, str], veto_scale: float, leg: float, max_name: float,
             capital_cap: Optional[float], unshortable: Set[str], adv_usd: Mapping[str, float], participation: float,
             kept: Optional[Set[str]] = None, short_leg: Optional[float] = None) -> DayPlan:
    """`leg` is the long side's share of the capital and `short_leg` the short side's (the same when not given). `book` is the stored book with the alert weights in force that day (at.active_risk_weights; they expire); `allowed` the names that may
    be held (stocks over the size floor); `closes`
    the latest stored close per name, which a held name's venue mark replaces; `kept` held names missing from the size table to leave alone."""
    kept = set(kept or ())
    full = book
    short_per_long = 1.0 if short_leg is None else short_leg / leg
    day = {**book, "long": at.picks_only(book["long"], allowed), "short": at.picks_only(book["short"], allowed)}

    def weigh(b: Mapping[str, Any]) -> Dict[str, float]:
        w = at.target_weights(b["long"], b["short"], leg, short_tilt=short_per_long, weights=day.get("risk_weights") or None)
        return at.apply_vetoes(w, vetoes, veto_scale) if vetoes else w

    weights = weigh(at.with_kept(day, full, kept) if kept else day)
    held = {p.symbol.upper(): float(p.qty) for p in positions}
    prices = {t: float(v) for t, v in closes.items()}
    for p in positions:
        if p.current_price > 0:
            prices[p.symbol.upper()] = p.current_price
    unpriced_held = {
        t for t in (set(held) & set(managed) & set(weights))
        if weights.get(t) and not (prices.get(t) and prices[t] > 0)
    }
    if unpriced_held:
        kept = kept | unpriced_held
    foreign = sum(max(0.0, p.market_value) for p in positions if p.symbol.upper() not in managed | set(weights))   # as the live trader
    equity = max(0.0, float(portfolio_value) - foreign)
    if capital_cap is not None:
        equity = min(equity, capital_cap)
    weights = at.cap_weights(weights, max_name)
    target = {t: q for t, q in at.target_shares(weights, equity, prices, max_name).items() if t not in kept}
    weights = {t: w for t, w in weights.items() if t not in kept}
    target, balance = at.balance_legs(target, held, kept, prices, unshortable, adv_usd, participation, short_per_long=short_per_long)
    plans = at.plan_orders(target, {t: q for t, q in held.items() if t not in kept}, managed - kept, prices)
    plans, _ = at.without_unshortable(plans, unshortable)
    plans = [at.liquidity_capped(p, prices.get(p.symbol, 0.0), adv_usd.get(p.symbol), participation) for p in plans]
    return DayPlan([p for p in plans if p.qty > 0], list(balance["blocked_unshortable"]), weights, target, equity)


__all__ = ["DayPlan", "Held", "plan_day"]
