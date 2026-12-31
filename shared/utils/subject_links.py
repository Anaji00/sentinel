"""Which subjects an event bears on, as `subject:<kind>:<id>` tags (13 December 2026). Pure.

Events named their subject in separate namespaces (a ship number, a market slug, a feed name), so most never joined anything. This
reads what the event already carries (exposures, sector/country/zone tags, a resolved company) and, for worded events, the names in
its text, and says them one way. Kinds: stock, coin, commodity, market (a fund or index), country, theme, zone.

A `subject:` tag is not an exposure: it gives no rule or reasoning gate an instrument it did not already have. No model call.
"""
from __future__ import annotations

import re
from typing import Iterable, List, Mapping, Optional

from shared.utils.equities import asset_class
from shared.utils.headline_mapping import COUNTRY_ETFS, THEMES, map_headline
from shared.utils.market_entities import country_code, entities_in, index_bet_fund, is_price_bet
from shared.utils.ordinary_names import is_only_a_word

PREFIX = "subject:"
MAX_SUBJECTS = 12
# Events whose words say what they are about. Positions, prints and prices name their subject in fields.
TEXT_TYPES = frozenset({"headline", "social_signal", "regulatory_event", "filing", "prediction_market_trade"})
FUNDS = frozenset({
    "SPY", "QQQ", "IWM", "DIA", "TLT", "IEF", "HYG", "UUP", "VIXY", "JETS", "ITA", "SOXX", "XLF", "XLV", "XLE", "XBI", "CIBR", "REMX",
    "URA", "LIT", "SLX", "USO", "UNG", "BNO", "GLD", "SLV", "FXI", "MCHI",
}) | frozenset(s for _, _, etfs in COUNTRY_ETFS for s in etfs)
_BUNDLES = {f"sector:{t.sector}".lower().replace(" ", "_"): frozenset(t.instruments) for t in THEMES}
_BUNDLES.update({f"country:{iso}".lower(): frozenset(etfs) for iso, _, etfs in COUNTRY_ETFS})
_COMMODITY_SYMBOLS = {"Crude Oil": "CL=F", "Natural Gas": "NG=F", "Gold": "GC=F", "Silver": "SI=F", "Copper": "HG=F",
                      "Wheat": "ZW=F", "Uranium": "URA", "Lithium": "LIT"}
# What the sector list does not cover and markets price anyway.
_MACRO = (
    ("inflation", re.compile(r"\b(?:CPI|PCE|inflation)\b", re.IGNORECASE)),
    ("jobs", re.compile(r"\b(?:nonfarm|payrolls|unemployment|jobless)\b", re.IGNORECASE)),
    ("growth", re.compile(r"\b(?:recession|GDP)\b", re.IGNORECASE)),
    ("elections", re.compile(r"\b(?:elections?|run-?off|referendum)\b", re.IGNORECASE)),
)
_TICKER = re.compile(r"^[A-Z]{1,5}(?:\.[A-Z])?$")
_COIN_SUFFIX = re.compile(r"(?:-USDT-SWAP|-USD-SWAP|-USDT|-USD|USDT|USD)$")
_PRICE_BET_COIN = (("btc", "BTC"), ("bitcoin", "BTC"), ("eth", "ETH"), ("sol", "SOL"), ("xrp", "XRP"), ("doge", "DOGE"))


def _instrument(symbol: str) -> Optional[str]:
    s = symbol.strip().upper()
    kind = asset_class(s)
    if kind == "commodity":
        return f"commodity:{s}"
    if kind == "crypto":
        return f"coin:{_COIN_SUFFIX.sub('', s) or s}"
    if s in FUNDS or kind in ("index", "macro_factor"):
        return f"market:{s}"
    # Five letters ending in F is a foreign share traded over the counter: the company is already there under its listing.
    return f"stock:{s}" if kind == "equity" and _TICKER.match(s) and not (len(s) == 5 and s.endswith("F")) else None


def subjects_of(event_type: str, tags: Iterable[str], primary_id: Optional[str], primary_type: Optional[str],
                text: Optional[str], names: Mapping[str, str]) -> List[str]:
    """The event's subjects, most certain first, capped."""
    low = [str(t).lower() for t in tags or []]
    primary = str(primary_id or "").strip()
    found: List[str] = []

    if event_type == "prediction_market_trade" and is_price_bet(primary):
        fund = index_bet_fund(primary)
        if fund:
            return [f"{PREFIX}market:{fund}"]
        coin = next((c for key, c in _PRICE_BET_COIN if key in primary.lower()), None)
        return [f"{PREFIX}coin:{coin}"] if coin else []

    # "TRUMP" is also a coin and "PM" a stock: a word the reader could not type is not looked up as either.
    # An "instrument" is a symbol from structured data (price anomalies, insider trades, block trades): 1,403 events a day
    # went untagged before 16 Dec 2026.
    if primary_type not in ("unknown", "country", "media_source") and (
            primary_type in ("company", "instrument") or asset_class(primary.upper()) == "crypto"):
        found.append(_instrument(primary) or "")
    elif primary_type == "country" and primary:
        # Any spelling the table reads ("U.K.", "S. Korea"), 17 Dec 2026.
        code = country_code(primary)
        found.append(f"country:{code}" if code else "")

    # A sector or country story "exposes" a bundle of names. The story is about the theme, not about each of them.
    bundled = frozenset().union(*(_BUNDLES[t] for t in low if t in _BUNDLES))
    for t in tags or []:
        t = str(t)
        head, _, rest = t.partition(":")
        head = head.lower()
        if not rest:
            continue
        if head == "exposes" and rest.upper() not in bundled:
            found.append(_instrument(rest) or "")
        elif head == "sector":
            found.append(f"theme:{rest.lower()}")
        elif head == "country" and len(rest) == 2:
            found.append(f"country:{rest.upper()}")
        elif head == "zone":
            found.append(f"zone:{rest.lower()}")

    if event_type in TEXT_TYPES and text:
        for name in entities_in(text, primary.lower(), names):
            if name in _COMMODITY_SYMBOLS:
                found.append(f"commodity:{_COMMODITY_SYMBOLS[name]}")
            elif country_code(name):
                found.append(f"country:{country_code(name)}")
            elif not is_only_a_word(name, text):
                found.append(_instrument(name) or "")
        for a in map_headline(text):
            kind, _, rest = a.via.partition(":")
            if kind == "sector":
                found.append(f"theme:{rest.lower().replace(' ', '_')}")
            elif kind == "country":
                found.append(f"country:{rest.upper()}")
            elif kind == "zone":
                found.append(f"zone:{rest.lower()}")
        found += [f"theme:{theme}" for theme, pattern in _MACRO if pattern.search(text)]

    return [PREFIX + s for s in dict.fromkeys(found) if s][:MAX_SUBJECTS]


__all__ = ["PREFIX", "MAX_SUBJECTS", "TEXT_TYPES", "FUNDS", "subjects_of"]
