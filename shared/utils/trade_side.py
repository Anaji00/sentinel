"""Which way a trade or a price move points: 1 up, -1 down, 0 when the event does not say. No I/O.

For alert rules whose name claims a direction, such as an insider trade and an option bet ahead of a price move: the three were joined without asking
whether they pointed the same way (26 Dec 2026)."""
from __future__ import annotations

from typing import Any, Iterable, Optional

# A sale under a plan set months before, or one the insider makes every year, says nothing about what comes next.
PLANNED = frozenset({"planned_10b5_1", "insider_routine"})


def side_of(kind: str, tags: Optional[Iterable[Any]], move_pct: Optional[float] = None) -> int:
    """`tags` as the enrichers write them (services/enrichment/enrichers/tradfi.py). An insider's grant, gift or tax sale has no side."""
    have = {str(t).lower() for t in tags or ()}
    if kind == "insider_trade":
        if have & PLANNED:
            return 0
        return 1 if "open_market_buy" in have else -1 if "open_market_sale" in have else 0
    if kind == "options_flow":
        contract = ("call" in have) - ("put" in have)
        return contract * (("buyer_initiated" in have) - ("seller_initiated" in have))
    if kind == "equity_block":
        return ("aggressor_buy" in have) - ("aggressor_sell" in have)
    if kind in ("market_anomaly", "price_anomaly") and move_pct:
        return 1 if move_pct > 0 else -1
    return 0
