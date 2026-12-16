"""What a prediction market is about (13 December 2026). Pure.

A market's subject was its own slug, so 18,653 trades in three days joined no company, country or commodity. The
question is read once, against the SEC name table and two short lists; no model is called.
"""
from __future__ import annotations

import re
from typing import Dict, List, Mapping, Sequence, Tuple

# Minute and hour up-or-down bets say nothing about the world beyond the price they are a bet on.
_SHORT = re.compile(r"(updown|up-or-down)-\d+[mh](-|$)")
# A bet on where a price will be. Six in ten market trades in two days were these (13 Dec 2026): they repeat the price feed.
# Index range bets (Kalshi KXINXY, KXNASDAQ100Y) and "will the price of bitcoin be between" titles were missed (15 Dec 2026).
_PRICE_BET = re.compile(r"(updown|up-or-down)|^kx(btc|eth|sol|xrp|doge|inx|nasdaq100)|"
                        r"(bitcoin|ethereum|solana|xrp)-(above|below|price)|price-of-(bitcoin|ethereum|solana|xrp)")
# What an index bet is a bet on: the fund that tracks it.
INDEX_BETS: Sequence[Tuple[str, str]] = (("kxinx", "SPY"), ("kxnasdaq100", "QQQ"))
# One table for every reader (15 Dec 2026: 8% of headlines named a country outside the old 22). Names that are also people
# or US states (Georgia, Jordan, Chad, Guinea) are left out: a wrong country is worse than none.
COUNTRY_CODES: Mapping[str, str] = {
    "China": "CN", "Taiwan": "TW", "Russia": "RU", "Ukraine": "UA", "Iran": "IR", "Israel": "IL", "Saudi Arabia": "SA",
    "North Korea": "KP", "South Korea": "KR", "Japan": "JP", "India": "IN", "Venezuela": "VE", "Mexico": "MX", "Canada": "CA",
    "Germany": "DE", "France": "FR", "United Kingdom": "GB", "Turkey": "TR", "Yemen": "YE", "Lebanon": "LB", "Syria": "SY",
    "Qatar": "QA", "Hong Kong": "HK", "Australia": "AU", "Iraq": "IQ", "Brazil": "BR", "Indonesia": "ID", "Colombia": "CO",
    "Gaza": "PS", "Argentina": "AR", "Chile": "CL", "Peru": "PE", "Ecuador": "EC", "Bolivia": "BO", "Cuba": "CU",
    "Panama": "PA", "Egypt": "EG", "Libya": "LY", "Sudan": "SD", "South Sudan": "SS", "Ethiopia": "ET", "Nigeria": "NG", "South Africa": "ZA",
    "Kenya": "KE", "Algeria": "DZ", "Morocco": "MA", "Pakistan": "PK", "Afghanistan": "AF", "Bangladesh": "BD",
    "Vietnam": "VN", "Thailand": "TH", "Malaysia": "MY", "Philippines": "PH", "Singapore": "SG", "Myanmar": "MM",
    "Kazakhstan": "KZ", "Azerbaijan": "AZ", "Armenia": "AM", "Belarus": "BY", "Poland": "PL", "Italy": "IT", "Spain": "ES",
    "Netherlands": "NL", "Switzerland": "CH", "Sweden": "SE", "Norway": "NO", "Finland": "FI", "Greece": "GR",
    "Hungary": "HU", "Romania": "RO", "Oman": "OM", "Kuwait": "KW", "Bahrain": "BH", "United Arab Emirates": "AE",
    "Somalia": "SO", "New Zealand": "NZ", "Denmark": "DK", "Greenland": "GL",
}
COUNTRIES: Sequence[str] = tuple(COUNTRY_CODES)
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


def index_bet_fund(market_id: str) -> str:
    """The fund an index range bet is about, or "" when it is not one."""
    low = str(market_id or "").lower()
    return next((fund for prefix, fund in INDEX_BETS if low.startswith(prefix)), "")


def name_index(names_by_ticker: Mapping[str, Sequence[str]]) -> Mapping[str, str]:
    """{lower-case company name: ticker}, without names too short or too ordinary to trust on their own. A preferred or
    other share class (ORCL-PD, MET-PF) gives way to its common share where that is listed: 344 names went to a class
    symbol the tagger rejects (15 Dec 2026)."""
    out: Dict[str, str] = {}
    for t, names in names_by_ticker.items():
        root = t.split("-", 1)[0]
        ticker = root if "-" in t and root in names_by_ticker else t
        for n in names:
            if len(n) >= 4 and n not in _WORDS and (n not in out or "-" in out[n]):
                out[n] = ticker
    return out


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
    # Longest names first, each match blanked out, so "South Sudan" is not also Sudan.
    for c in sorted(COUNTRIES, key=len, reverse=True):
        if f" {c.lower()} " in lowered:
            found.append(c)
            lowered = lowered.replace(f" {c.lower()} ", " | ")
    found += [label for key, label in COMMODITIES.items() if f" {key} " in lowered]
    return list(dict.fromkeys(found))[:MAX_ENTITIES]


__all__ = ["COMMODITIES", "COUNTRIES", "COUNTRY_CODES", "INDEX_BETS", "entities_in", "index_bet_fund", "is_price_bet",
           "is_short_horizon", "name_index"]
