"""Wording of alerts whose family measures the size of a move, not its sign (layer audit 18 Nov, finding 1; wording only, tier and delivery unchanged). Pure."""
from __future__ import annotations

from typing import Optional

from shared.utils import switches

# Families graded "moves more": the date-clustered tests found a size-of-move effect and no direction.
UNDIRECTED_FAMILIES = ("peer cointegration",)
NOTE = "Direction is not predicted: this alert flags an unusually large move in the stock, not whether it goes up or down."


def direction_note(rule_name: object) -> Optional[str]:
    """The one-line note for an undirected-family alert, else None."""
    name = str(rule_name or "").lower()
    return NOTE if any(f in name for f in UNDIRECTED_FAMILIES) else None


# No event this rule reads says where a trade was done, so its name promises what it never holds. The stored name stays: grades are kept under it.
SHOWN_AS = {"Dark Pool & Options Flow Accumulation": "Options Trades & Other Stock Activity"}


def shown(text: str) -> str:
    """An alert's stored name or text as a reader should see it, under STOCK_TRADE_WORDS. For display only, never to look a rule up."""
    if switches.set_on(switches.STOCK_TRADE_WORDS):
        for stored, better in SHOWN_AS.items():
            text = text.replace(stored, better)
    return text


__all__ = ["NOTE", "SHOWN_AS", "UNDIRECTED_FAMILIES", "direction_note", "shown"]
