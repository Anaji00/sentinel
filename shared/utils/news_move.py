"""Whether a market reading can stand as a stock's reaction to a headline. Pure; no I/O.

"Headline Market Impact Convergence" took any unusual candle: on 31 December 2026 airline headlines were joined to United +0.56% and Delta +0.34%, and
an Iran headline to fifteen moves of FRO between 0.26% and 1.26% over 1 to 15 minutes. Such a candle is unusual for its minute and small for the stock.

Two tests, behind NEWS_NEEDS_A_MOVE=1. A price move counts from MIN_MOVE_PCT, the size "Physical Disruption & Freight Repricing" already asks for.
And where the headline is plainly good or bad for the company it is about, a reading in that stock that points the other way is not its effect. The
second test is for that company alone: a war headline is bad news and lifts tanker owners and oil. The "semantic:negative" label is not used: it is
the running tone of the names in a headline ("US", "Iran"), not of the headline.
"""
from __future__ import annotations

from typing import Any, Iterable, Optional

from shared.utils.trade_side import side_of

RULE_ID = "rule_news_financial_impact"
MIN_MOVE_PCT = 1.5
PRICE_KINDS = frozenset({"market_anomaly", "price_anomaly"})


def can_be_the_reaction(kind: str, tags: Optional[Iterable[Any]], move_pct: Optional[float], *, own_stock: bool, tone: Optional[int],
                        min_move: float = MIN_MOVE_PCT) -> bool:
    """`tone` is the headline's reading for its subject (-1, 0, 1 or None), `own_stock` whether this reading is in that subject. A price reading that
    states no move, such as a volume spike, is not judged on size."""
    if kind in PRICE_KINDS and move_pct is not None and abs(move_pct) < min_move:
        return False
    return not (own_stock and tone and side_of(kind, tags, move_pct) == -tone)


__all__ = ["MIN_MOVE_PCT", "PRICE_KINDS", "RULE_ID", "can_be_the_reaction"]
