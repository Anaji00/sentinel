"""What a prediction market is about (13 December 2026). Pure.

A market's subject was its own slug, so 18,653 trades in three days joined no company, country or commodity. The
question is read once, against the SEC name table and two short lists; no model is called.
"""
from __future__ import annotations

import re
from typing import List, Mapping, Sequence

# Minute and hour up-or-down bets say nothing about the world beyond the price they are a bet on.
_SHORT = re.compile(r"(updown|up-or-down)-\d+[mh](-|$)")
# A bet on where a price will be. Six in ten market trades in two days were these (13 Dec 2026): they repeat the price feed.
_PRICE_BET = re.compile(r"(updown|up-or-down)|^kx(btc|eth|sol|xrp|doge)|(bitcoin|ethereum|solana|xrp)-(above|below|price)")
COUNTRIES: Sequence[str] = (
    "China", "Taiwan", "Russia", "Ukraine", "Iran", "Israel", "Saudi Arabia", "North Korea", "South Korea", "Japan", "India",
    "Venezuela", "Mexico", "Canada", "Germany", "France", "United Kingdom", "Turkey", "Yemen", "Lebanon", "Syria", "Qatar",
)
COMMODITIES: Mapping[str, str] = {
    "crude": "Crude Oil", "wti": "Crude Oil", "brent": "Crude Oil", "natural gas": "Natural Gas", "gold": "Gold",
    "silver": "Silver", "copper": "Copper", "wheat": "Wheat", "uranium": "Uranium", "lithium": "Lithium",
}
# Company names that are also everyday words: matched only as part of a longer name.
_WORDS = frozenset({"target", "gap", "block", "match", "open", "snap", "visa", "best", "will", "price", "more", "next",
                    "world", "house", "trade", "market", "election", "president", "bill", "deal", "rate", "cut"})
MAX_ENTITIES = 6


def is_short_horizon(slug: str) -> bool:
    return bool(_SHORT.search(str(slug).lower()))


def is_price_bet(market_id: str) -> bool:
    return bool(_PRICE_BET.search(str(market_id or "").lower()))


def name_index(names_by_ticker: Mapping[str, Sequence[str]]) -> Mapping[str, str]:
    """{lower-case company name: ticker}, without names too short or too ordinary to trust on their own."""
    return {n: t for t, names in names_by_ticker.items() for n in names if len(n) >= 4 and n not in _WORDS}


def entities_in(question: str, slug: str, index: Mapping[str, str]) -> List[str]:
    """Tickers, countries and commodities the question names. A company name counts only where it is written as a name,
    with a capital, so "the price target" is not Target."""
    if is_short_horizon(slug):
        return []
    words = re.findall(r"[A-Za-z][A-Za-z&'\-]*", question or "")
    found: List[str] = []
    for i, word in enumerate(words):
        if not word[0].isupper():
            continue
        for size in (3, 2, 1):
            name = " ".join(words[i:i + size]).lower().replace("'s", "")
            # One word straight after another name is part of it: "Satoshi Nakamoto" is a person, not Nakamoto Inc.
            surname = size == 1 and i > 0 and words[i - 1][0].isupper() and words[i - 1].lower() not in _WORDS
            if i + size <= len(words) and name in index and not surname:
                found.append(index[name])
                break
    lowered = f" {' '.join(words).lower()} "
    found += [c for c in COUNTRIES if f" {c.lower()} " in lowered]
    found += [label for key, label in COMMODITIES.items() if f" {key} " in lowered]
    return list(dict.fromkeys(found))[:MAX_ENTITIES]


__all__ = ["COMMODITIES", "COUNTRIES", "entities_in", "is_price_bet", "is_short_horizon", "name_index"]
