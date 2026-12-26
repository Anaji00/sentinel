"""Prediction-market prices beside the news: when a market's question names what an alert is about, its latest traded price is shown as the
market's, never as ours. A model sees it only under SCENARIO_MARKET_FIRST, which is off (26 Dec 2026).

Built 5 December 2026. Pure; no I/O.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Sequence

from shared.utils.untrusted_text import sanitize_untrusted

SHOWN = 2
MIN_VOLUME = 250_000.0              # dollars traded in the market's life: a thin market's price is one person's opinion
SPORT = ("sport", "soccer", "football", "cricket", "tennis", "basketball", "baseball", "esport")


@dataclass(frozen=True)
class Market:
    question: str
    price: str                      # "yes 96%" or "Bahrain 97%"
    volume: float
    venue: str


def _num(x: Any) -> Optional[float]:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if 0.0 <= v else None


def parse(source: str, data: Any) -> Optional[Market]:
    """One stored trade's market, or None when it is thin, a sport, settled or unpriced."""
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            return None
    if not isinstance(data, Mapping):
        return None
    question, volume = str(data.get("question") or ""), _num(data.get("total_volume"))
    if not question or volume is None or volume < MIN_VOLUME or any(s in str(data.get("category") or "").lower() for s in SPORT):
        return None
    side, p = "yes", _num(data.get("yes_probability"))
    prices = data.get("outcome_prices")
    if p is None and isinstance(prices, Mapping) and prices:
        priced = [(str(k), v) for k, v in ((k, _num(v)) for k, v in prices.items()) if v is not None]
        if not priced:
            return None
        side, p = max(priced, key=lambda kv: kv[1])
    if p is None or not 0.01 < p < 0.99:                # at the ends it is settled or untraded, not a view
        return None
    return Market(sanitize_untrusted(question, max_chars=160), f"{sanitize_untrusted(side, max_chars=40)} {p:.0%}", volume, source.title())


def matching(markets: Sequence[Market], terms: Sequence[str]) -> List[Market]:
    """The most traded markets whose question has one of `terms` as whole words."""
    words = [t.strip().lower() for t in terms if len(t.strip()) > 2]
    if not words:
        return []
    pattern = re.compile(r"(?<![a-z0-9])(?:" + "|".join(re.escape(w) for w in words) + r")(?![a-z0-9])")
    return sorted((m for m in markets if pattern.search(m.question.lower())), key=lambda m: -m.volume)[:SHOWN]


def lines(markets: Sequence[Market]) -> List[str]:
    return [f"Market price, not ours ({m.venue}, ${m.volume / 1e6:.1f}m traded): \"{m.question}\" {m.price}." for m in markets]


__all__ = ["MIN_VOLUME", "Market", "lines", "matching", "parse"]
