"""What a prediction market is about (13 December 2026). Pure.

A market's subject was its own slug, so 18,653 trades in three days joined no company, country or commodity. The
question is read once, against the SEC name table and two short lists; no model is called.
"""
from __future__ import annotations

import re
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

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
    # The rest of the world (17 Dec 2026, N15): 25-70% of the general feeds' headlines had no subject, mostly countries this table
    # lacked or wrote differently ("UK", "S. Korea", "Uganda", "Kosovo"). The same rule as above: Niger (the Niger Delta is in
    # Nigeria), Jersey, Iceland (a supermarket chain), Monaco (a Grand Prix, a football club), Dominica, England, Scotland and Wales (sports teams, a person) are left out, and so is the United States,
    # which nearly every story touches. A longer name is matched first, so "Northern Ireland" is GB and "American Samoa" is not
    # Samoa. Pass marks: reports/Expansion N11-N16 pre-registration - 17 Dec.md.
    "Ireland": "IE", "Portugal": "PT", "Belgium": "BE", "Austria": "AT", "Luxembourg": "LU",
    "Czech Republic": "CZ", "Slovakia": "SK", "Slovenia": "SI", "Croatia": "HR", "Serbia": "RS",
    "Bosnia": "BA", "Montenegro": "ME", "North Macedonia": "MK", "Albania": "AL", "Kosovo": "XK", "Bulgaria": "BG",
    "Moldova": "MD", "Estonia": "EE", "Latvia": "LV", "Lithuania": "LT", "Cyprus": "CY", "Malta": "MT",
    "Mongolia": "MN", "Nepal": "NP", "Sri Lanka": "LK", "Cambodia": "KH", "Laos": "LA", "Brunei": "BN", "Macau": "MO",
    "Uzbekistan": "UZ", "Turkmenistan": "TM", "Tajikistan": "TJ", "Kyrgyzstan": "KG", "Palestine": "PS",
    "West Bank": "PS", "Tunisia": "TN", "Mauritania": "MR", "Mali": "ML", "Burkina Faso": "BF", "Senegal": "SN",
    "Gambia": "GM", "Guinea-Bissau": "GW", "Sierra Leone": "SL", "Liberia": "LR", "Ivory Coast": "CI", "Ghana": "GH",
    "Togo": "TG", "Benin": "BJ", "Cameroon": "CM", "Gabon": "GA", "Equatorial Guinea": "GQ", "Central African Republic": "CF",
    "Democratic Republic of the Congo": "CD", "Uganda": "UG", "Rwanda": "RW", "Burundi": "BI", "Tanzania": "TZ", "Eritrea": "ER", "Djibouti": "DJ", "Angola": "AO",
    "Zambia": "ZM", "Zimbabwe": "ZW", "Malawi": "MW", "Mozambique": "MZ", "Madagascar": "MG", "Mauritius": "MU",
    "Botswana": "BW", "Namibia": "NA", "Lesotho": "LS", "Eswatini": "SZ", "Cape Verde": "CV", "Seychelles": "SC",
    "Western Sahara": "EH", "Guatemala": "GT", "Honduras": "HN", "El Salvador": "SV", "Nicaragua": "NI",
    "Costa Rica": "CR", "Haiti": "HT", "Dominican Republic": "DO", "Jamaica": "JM", "Bahamas": "BS", "Barbados": "BB",
    "Trinidad and Tobago": "TT", "Belize": "BZ", "Guyana": "GY", "Suriname": "SR", "Paraguay": "PY", "Uruguay": "UY",
    "Puerto Rico": "PR", "Fiji": "FJ", "Papua New Guinea": "PG", "Samoa": "WS", "American Samoa": "AS",
    "Solomon Islands": "SB", "Vanuatu": "VU", "Tonga": "TO",
}
COUNTRIES: Sequence[str] = tuple(COUNTRY_CODES)
# Other ways a headline writes a country, each read as the table's own name, so a reader only ever sees "United Kingdom".
# Keys are written the way the text is read: words only, lower case, so "U.K." is "u k" and "S. Korean" is "s korean". The
# Korean forms are Yonhap's usual headline style ("S. Korean stocks"). Demonyms of other countries are not added here.
COUNTRY_ALIASES: Mapping[str, str] = {
    "uk": "United Kingdom", "u k": "United Kingdom", "britain": "United Kingdom", "great britain": "United Kingdom",
    "northern ireland": "United Kingdom",
    "s korea": "South Korea", "s korean": "South Korea", "south korean": "South Korea",
    "n korea": "North Korea", "n korean": "North Korea", "north korean": "North Korea",
    "uae": "United Arab Emirates", "u a e": "United Arab Emirates", "czechia": "Czech Republic",
    "dr congo": "Democratic Republic of the Congo", "drc": "Democratic Republic of the Congo",
    "democratic republic of congo": "Democratic Republic of the Congo",
}
# Abbreviations whose letters would otherwise run into a country's: "U.S. Korea talks" is not "S. Korea", "U.N. Korea
# resolution" is not "N. Korea". Blanked before countries are read.
_NOT_COUNTRY_LETTERS = (" u s a ", " u s ", " u n ")
# A wire service's tag at the front of a headline, "(LEAD)", "(2nd LD)", "(URGENT)", "(News Focus)": read as a name, it gave
# the primary entity "LD" (17 Dec 2026). Only the wire's own words are stripped: a bracket at the front can also hold the stock,
# "(NVDA) Nvidia jumps", which the ticker reader needs (code review, 17 Dec 2026). The 14 days to 17 Dec held only these.
_WIRE_WORDS = (r"(?:\d+(?:st|nd|rd|th)\s+LD|LEAD|URGENT|UPDATE(?:\s+\d+)?|BREAKING|REFILE|CORRECTED|EXCLUSIVE|"
               r"News\s+(?:Focus|Analysis)|Yonhap\s+(?:Feature|Interview)|EDITORIAL\b[^()\[\]]{0,60})")
_WIRE_TAG = re.compile(r"^\s*(?:[(\[]\s*" + _WIRE_WORDS + r"\s*[)\]]\s*)+", re.IGNORECASE)
_COUNTRY_KEYS: Mapping[str, str] = {**{" ".join(re.findall(r"[A-Za-z][A-Za-z&'\-]*", n)).lower(): n for n in COUNTRY_CODES},
                                    **COUNTRY_ALIASES}
# Places a headline names in one word that the table above leaves out or spells in full.
_SHORT_PLACES = frozenset({"korea", "america", "europe", "asia", "africa"})
COMMODITIES: Mapping[str, str] = {
    "crude": "Crude Oil", "wti": "Crude Oil", "brent": "Crude Oil", "natural gas": "Natural Gas", "gold": "Gold",
    "silver": "Silver", "copper": "Copper", "wheat": "Wheat", "uranium": "Uranium", "lithium": "Lithium",
}
# Company names that are also everyday words: matched only as part of a longer name.
_WORDS = frozenset({"target", "gap", "block", "match", "open", "snap", "visa", "best", "will", "price", "more", "next",
                    "world", "house", "trade", "market", "election", "president", "bill", "deal", "rate", "cut"})
# The one-word names of the SEC table that are dictionary words, read one by one on 24 Dec 2026: these headlines write for something
# else ("Spirit of the season", "Reliance" of India, "Paramount" the studio). Apple, Oracle, Shell and the like are left in.
_WORDS |= frozenset("""accolade acorn advent affirm align allied allot alpha amaze amplify amplitude arena array aspen atlas aura authentic
 aware ball bandwidth banner bark beyond booking buckle cactus cantaloupe carpenter cheer chord circle citizens city click coffee compass
 concept construction consumers cool correlate crane crescent crown decent deluxe diagnostics disco diversified dragonfly eastern elastic
 emerald employers enact encore endeavor ensign envoy epsilon equitable evergreen expand exponent extreme farmland fathom figs fluent fold
 forge fortress fossil founder franchise freedom freight frontier fuse gates genesis genetic genie genius glimpse gorilla grab gravity guess
 guild harmonic harrow hello highway honest humble icon immersion integer intelligent inter interface intrusion joint kindly latch lattice
 legible leopard liberty lineage lion lotus lucid maiden mastermind mercury meridian mind minerals mint molecular momentum monogram mosaic
 mystic navigator news nice noble noodles northern northwestern nova oblong opera ouster paid paramount pennant perfect pineapple poet pony
 pool popular porch post premier priority progressive pros quantum reed reliability reliance remark repay revolve ring riot root rumble
 scholastic scientific seek seer sharps shoals slam snail sound southern spar spire spirit star stem stride summit sunrise surgery team
 tenable tilt toast torrid tower track transact triumph ultimate unit universal verb versus viper visionary vital waste waters weed worlds
 wrap yellow""".split())
MAX_ENTITIES = 6


def is_short_horizon(slug: str) -> bool:
    return bool(_SHORT.search(str(slug).lower()))


def is_price_bet(market_id: str) -> bool:
    return bool(_PRICE_BET.search(str(market_id or "").lower()))


def index_bet_fund(market_id: str) -> str:
    """The fund an index range bet is about, or "" when it is not one."""
    low = str(market_id or "").lower()
    return next((fund for prefix, fund in INDEX_BETS if low.startswith(prefix)), "")


def is_place_or_commodity(name: str) -> bool:
    """Whether a lower-case name on its own is a country or a commodity, whichever company also carries it."""
    return name in _COUNTRY_KEYS or name in COMMODITIES or name in _SHORT_PLACES


def name_index(names_by_ticker: Mapping[str, Sequence[str]]) -> Mapping[str, str]:
    """{lower-case company name: ticker}, without names too short or too ordinary to trust on their own. A preferred or
    other share class (ORCL-PD, MET-PF) gives way to its common share where that is listed: 344 names went to a class
    symbol the tagger rejects (15 Dec 2026)."""
    out: Dict[str, str] = {}
    for t, names in names_by_ticker.items():
        root = t.split("-", 1)[0]
        ticker = root if "-" in t and root in names_by_ticker else t
        for n in names:
            if len(n) >= 4 and n not in _WORDS and not is_place_or_commodity(n) and (n not in out or "-" in out[n]):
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
    for letters in _NOT_COUNTRY_LETTERS:
        lowered = lowered.replace(letters, " | ")
    # Longest names first, each match blanked out, so "South Sudan" is not also Sudan.
    for key in sorted(_COUNTRY_KEYS, key=len, reverse=True):
        if f" {key} " in lowered:
            found.append(_COUNTRY_KEYS[key])
            lowered = lowered.replace(f" {key} ", " | ")
    found += [label for key, label in COMMODITIES.items() if f" {key} " in lowered]
    return list(dict.fromkeys(found))[:MAX_ENTITIES]


def country_code(name: Optional[str]) -> Optional[str]:
    """The ISO code of a country however it is written ("U.K.", "S. Korea", "Japan"), or None."""
    key = " ".join(re.findall(r"[A-Za-z][A-Za-z&'\-]*", name or "")).lower()
    canonical = _COUNTRY_KEYS.get(key)
    return COUNTRY_CODES.get(canonical) if canonical else None


def strip_wire_tags(title: Optional[str]) -> str:
    """The headline without a wire service's bracketed tags at its front, for reading names; the stored headline keeps them."""
    return _WIRE_TAG.sub("", title or "", count=1)


__all__ = ["COMMODITIES", "COUNTRIES", "COUNTRY_ALIASES", "COUNTRY_CODES", "country_code", "strip_wire_tags", "INDEX_BETS", "entities_in", "index_bet_fund", "is_place_or_commodity", "is_price_bet",
           "is_short_horizon", "name_index"]
