"""Shadow run of the Almgren-Chriss shortfall gate on the trader's planned orders. Pure; records what the gate would decide and changes nothing.

Spread: the median live IEX top-of-book spread over regular hours when the name has enough quotes (the free feed covers about 45 names), else
the daily-bar Corwin-Schultz spread scaled by the median quote/bar ratio measured on the names that have both, else unscaled and labelled so. Measured
21 Nov: bar spreads read about 3x the IEX quote spread (median 87 vs 31 bps), and IEX itself is wider than the consolidated quote, so both are upper
bounds. Volatility is Yang-Zhang and liquidity the 20-day average dollar volume, both from daily bars. The edge is one stated reference
(B1's measured monthly alpha, MODEL_TRIALS F1, +0.66% a month, t 1.36) applied to every name: it is a whole-book figure, not a per-name forecast, so a
verdict here says whether the book's measured edge would cover that order's cost, nothing more. A name with a missing input is recorded as unknown.

`cost_bps` and `would_pass` compare that edge with a ONE-WAY cost and are kept so the series that began on 23 Nov stays comparable. They are lenient:
at the 1.5 bar a 44 bps one-way cost passes against 66 although getting in and out costs 88. From 27 Nov each row also carries the round trip and its
verdict, for orders that open or add only (a close or trim is never gated: refusing an exit adds risk). Borrow on a short is NOT in the round trip
(the planned order does not carry a fee), so a short's round-trip verdict is still lenient and says so. No per-name edge exists yet."""
import statistics
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import microstructure as ms
from shared.utils.trading_costs import shortfall_cost_bps, shortfall_gate

REFERENCE_EDGE_BPS = 66.0
OPENING_REASONS = ("open", "add", "flip-open")
BARS_NEEDED = 21
MIN_OVERLAP = 10         # names with both a quote and bar spread before the bar estimate is rescaled
SCALE_BOUNDS = (0.1, 1.0)  # bars are only ever scaled down: the bar estimate overstates, and a larger scale would invent spread


def _spread_bps(bars: Sequence[ms.Bar]) -> Optional[float]:
    cs = ms.corwin_schultz([b[1] for b in bars], [b[2] for b in bars])
    return None if cs is None else cs * 1e4


def bars_scale(overlap: Mapping[str, Tuple[float, float]]) -> Optional[float]:
    """Median quote/bar spread ratio over `overlap` ({symbol: (quote_bps, bar_bps)}), bounded; None under MIN_OVERLAP names."""
    ratios = [q / b for q, b in overlap.values() if q > 0 and b > 0]
    if len(ratios) < MIN_OVERLAP:
        return None
    return min(SCALE_BOUNDS[1], max(SCALE_BOUNDS[0], statistics.median(ratios)))


def bar_spread_bps(bars: Sequence[ms.Bar]) -> Optional[float]:
    return _spread_bps(bars) if len(bars) >= 2 else None


def shadow_verdicts(plans: Sequence[Any], prices: Mapping[str, float], bars_by_symbol: Mapping[str, Sequence[ms.Bar]],
                    adv_usd: Mapping[str, float], edge_bps: float = REFERENCE_EDGE_BPS,
                    quote_spread_bps: Optional[Mapping[str, float]] = None, bars_scale: Optional[float] = None) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for p in plans:
        sym = str(p.symbol).upper()
        bars = list(bars_by_symbol.get(sym) or [])
        usd = float(p.qty) * float(prices.get(sym) or 0.0)
        sigma = ms.yang_zhang([b[0] for b in bars], [b[1] for b in bars], [b[2] for b in bars], [b[3] for b in bars]) if len(bars) >= 4 else None
        quote = (quote_spread_bps or {}).get(sym)
        raw = bar_spread_bps(bars)
        if quote is not None:
            spread, source = quote, "iex_quote"
        elif raw is not None and bars_scale:
            spread, source = raw * bars_scale, "bars_scaled"
        elif raw is not None:
            spread, source = raw, "bars_unscaled"
        else:
            spread, source = None, "none"
        cost = shortfall_cost_bps(spread, sigma, usd, adv_usd.get(sym))
        ok, why = shortfall_gate(edge_bps, cost)
        opening = p.reason in OPENING_REASONS
        round_trip = None if cost is None else 2.0 * cost
        rt_ok, rt_why = shortfall_gate(edge_bps, round_trip) if opening else (None, "exit: not gated")
        rows.append({"round_trip_bps": None if round_trip is None else round(round_trip, 2), "would_pass_round_trip": rt_ok,
                     "round_trip_reason": rt_why, "borrow_included": False,
                     "symbol": sym, "side": p.side, "plan_reason": p.reason, "usd": round(usd, 2),
                     "spread_bps": None if spread is None else round(spread, 2), "spread_source": source,
                     "cost_bps": None if cost is None else round(cost, 2), "would_pass": ok, "reason": why})
    return rows


def summarise(rows: Sequence[Mapping[str, Any]]) -> Dict[str, int]:
    unknown = sum(1 for r in rows if r["cost_bps"] is None)
    gated = [r for r in rows if r.get("would_pass_round_trip") is not None]
    return {"orders": len(rows), "unknown": unknown, "would_veto": sum(1 for r in rows if not r["would_pass"] and r["cost_bps"] is not None),
            "opening_orders_gated_round_trip": sum(1 for r in gated if r["cost_bps"] is not None),
            "would_veto_round_trip": sum(1 for r in gated if r["would_pass_round_trip"] is False and r["cost_bps"] is not None)}
