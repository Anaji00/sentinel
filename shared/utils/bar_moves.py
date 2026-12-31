"""Whether a stock's price bar shows a move that happened. Pure, behind STOCK_MOVES_NEED_TRADING.

On 31 Dec 2026 one 500-share bar in TLT opened at 79.20, before the open, while the minutes before it stood at 78.60 to 78.65. It closed at 78.62
and was stored as six falls of 0.73%, over one minute to four hours, on "$0.0M" of trading. 31 of 3,947 moves in 24 hours read that way.

Holding a move to the prices before it was tried and left out: it refused 10 of 283 one-minute moves, two of them under the minimum here anyway,
and the three of the rest that were looked up were real quick reversals."""
from __future__ import annotations

from typing import Any, Mapping, Tuple

from shared.utils.insider_history import dollars

MIN_TRADED_USD = 50_000.0             # the moves that read "$0.0M"


def contents(block: Mapping[str, Any]) -> Tuple[str, int]:
    """Two windows that began with the same bar and hold as many bars hold the same bars, so the longer one repeats the shorter. The shortest one
    that finds the move unusual tells it: on 31 Dec 2026 47 of 151 such repeats had no one-minute event beside them."""
    return str(block["start_ts"]), int(block["count"])


def traded(notional: float, decimals: int, plain: bool) -> str:
    """The money traded, in millions; with `plain`, small amounts in thousands, so $39,310 is not "$0.0M"."""
    return dollars(notional) if plain else f"${notional / 1e6:.{decimals}f}M"


__all__ = ["MIN_TRADED_USD", "contents", "traded"]
