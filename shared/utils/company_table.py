"""One table of company names for headlines, generated from the SEC name table (24 December 2026). Pure.

Four matchers read a headline today: two hand-written lists, a ticker reader and a scan of the SEC names. They disagree, and they miss what
the SEC writes differently from a headline: "HONEYWELL INTERNATIONAL INC" (Honeywell), "SCHWAB CHARLES CORP" (Charles Schwab), names of two
or three letters (3M, Aon). Here every spelling is generated once, the longest name in the text wins (GE Vernova over GE), and funds, places
and everyday words are left out. Behind NEWS_COMPANY_TABLE, off until scripts/company_label_sample.py has scored it on 300 live headlines.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Collection, Dict, FrozenSet, List, Mapping, Set, Tuple

from shared.utils.discovery import _GENERIC
from shared.utils.entity_primary import HEADLINE_COMPANIES, refused_spans
from shared.utils.instrument_reach import COMMON_COMPANY_NAMES
from shared.utils.market_entities import _WORDS, is_place_or_commodity, strip_wire_tags

MAX_WORDS = 6

_LEGAL = frozenset("INC CORP CORPORATION CO COMPANY COMPANIES LTD LIMITED PLC LLC LP SA NV N V AG SE HOLDINGS HOLDING GROUP TRUST COM CLASS NEW OF "
                   "ADR DE MD PA FI".split())
_FUND = re.compile(r"\b(?:FUNDS?|ETFS?|ETNS?|SPDR|ISHARES|ACQUISITION|PORTFOLIO|INCOME TRUST|SHARES TRUST|MUNICIPAL)\b")
_STATE_SUFFIX = re.compile(r"[/\\]\s*[A-Za-z]{2,3}\s*[/\\]?\s*$")
_POSSESSIVE = re.compile(r"[’'`][Ss]$")
_NOT_ALNUM = re.compile(r"[^A-Za-z0-9]")
_WORD = re.compile(r"(?:[A-Z][.& ] ?)+[A-Z]\b(?![’'`])|[A-Za-z0-9]+(?:[’'`][A-Za-z]+)*")
_SHARE_CLASS = re.compile(r"-([A-Z])$")
_EXPLICIT = re.compile(r"(?<![A-Za-z0-9_])\$([A-Z]{1,5})\b|\((?:(?:NASDAQ|NYSE|AMEX):\s*)?([A-Z]{1,5})\)|\b(?:NASDAQ|NYSE|AMEX):\s*([A-Z]{1,5})\b")
_JOINERS = frozenset({"OF", "THE"})

# First words that a large company's name shares with ordinary prose, a place or a person: never enough on their own.
_NOT_ALONE = frozenset(name.upper() for name in _WORDS | _GENERIC) | frozenset("""AIR ANALOG ARCH ARCHER AUTOMATIC BAKER BANCORP CADENCE CARDINAL
 CARRIER CHARTER CHURCH COMFORT CONSOLIDATED COOPER EXTRA FAIR FEDERAL FIDELITY FIFTH GENUINE GLOBE HOST HUNT INTERACTIVE INTERCONTINENTAL
 INTUITIVE INVITATION IRON JACK KINDER LIVE MARATHON MARTIN MONOLITHIC MONSTER OLD PACKAGING PINNACLE PRINCIPAL QUEST REALTY REGIONS REPUBLIC
 ROCKET ROYAL SMITH STATE STEEL SUPER TAKE TRACTOR UNION WELLS WEST WESTERN BRISTOL BOSTON CAMDEN CINCINNATI COCA DEVON EDISON EDWARDS EMERSON
 ERIE ESSEX FERGUSON FRANKLIN GEN HARTFORD ILLINOIS JACOBS KIMBERLY LAS MID NORFOLK NORWEGIAN PALO PARKER PHILLIPS REGENCY ROSS TYLER WILLIS
 HUDSON VULCAN DOW NASDAQ MSCI USD TEN MONDAY TUESDAY WEDNESDAY THURSDAY FRIDAY SATURDAY SUNDAY JAN FEB MARCH APRIL JUNE JULY AUGUST SEPT OCT NOV
 DEC""".split())
# Given names in the SEC table. Never enough on their own; second in a registered name, they mean it was filed surname first.
_GIVEN_NAMES = frozenset("ARTHUR CHARLES ELI HENRY JACK PHILIP RALPH RAYMOND SIMON STANLEY WALT WILLIAM".split())
# Two words that a company's name shares with a place or a phrase.
_NOT_A_COMPANY = frozenset({"LAS VEGAS", "LOS ANGELES", "NEW YORK", "PALO ALTO", "SAN FRANCISCO", "UNITED STATES", "MID AMERICA", "NEW ENGLAND",
                            "PUBLIC SERVICE", "INTERNATIONAL BUSINESS", "BLACKROCK NEW YORK", "WALL STREET", "WHITE HOUSE", "RED SEA"})
# Spellings no rule derives, checked by hand. The two older hand lists are read as well.
EXCEPTIONS: Mapping[str, str] = {
    "3M": "MMM", "TSMC": "TSM", "WABTEC": "WAB", "SUPERMICRO": "SMCI", "SUPER MICRO": "SMCI", "LILLY": "LLY", "J AND J": "JNJ",
    "HARTFORD INSURANCE": "HIG", "GE": "GE", "GM": "GM", "IBM": "IBM", "AMD": "AMD", "UPS": "UPS", "KKR": "KKR", "AIG": "AIG", "CVS": "CVS",
    "LOWES": "LOW", "MCDONALDS": "MCD", "HP": "HPQ", "F5": "FFIV", "OREILLY": "ORLY", "OREILLY AUTOMOTIVE": "ORLY",
    "PACKAGING CORPORATION OF AMERICA": "PKG",
}


@dataclass(frozen=True)
class CompanyTable:
    """{upper-case name as a headline words it: ticker}, and the symbols an explicit "$NVDA" may name."""
    names: Mapping[str, str]
    tickers: FrozenSet[str]


@dataclass(frozen=True)
class _Word:
    """A word of a text: with its apostrophe closed up ("DOMINOS"), without a possessive ("DOMINO"), whether it is written as a name, and where."""
    joined: str
    bare: str
    named: bool
    start: int
    end: int


def _words(text: str) -> List[_Word]:
    """The words of a registered name or a headline as both sides compare them: no "and", and initials closed up ("J.B. Hunt" is JB HUNT)."""
    out: List[_Word] = []
    for m in _WORD.finditer(text):
        raw = m.group(0)
        if raw.lower() == "and":
            continue
        # "Snap-on" and "eBay" are names although the letter is small.
        named = not raw[0].islower() or raw[1:2].isupper() or (text[m.start() - 1:m.start()] == "-" and bool(out) and out[-1].named)
        out.append(_Word(_NOT_ALNUM.sub("", raw).upper(), _NOT_ALNUM.sub("", _POSSESSIVE.sub("", raw)).upper(), named, m.start(), m.end()))
    return out


def fold(text: str) -> str:
    """Without accents, letter for letter, so a position in the result is the same position in the text ("Estée" is Estee)."""
    return "".join(unicodedata.normalize("NFKD", ch)[0] if ord(ch) > 127 and ch not in "’‘" else ch for ch in text)


def _registered(alias: str) -> List[str]:
    """A registered name without its state suffix or a leading "The", from whole to bare: "NEWS CORP", "NEWS"."""
    words = [w.joined for w in _words(_STATE_SUFFIX.sub(" ", fold(alias)))]
    if len(words) > 1 and words[0] == "THE":
        words = words[1:]
    out = [" ".join(words)] if words else []
    while len(words) > 1 and words[-1] in _LEGAL:
        words.pop()
        out.append(" ".join(words))
    return out


def _common_share(ticker: str, listed: Collection[str]) -> str:
    root = ticker.split("-", 1)[0]
    return root if root in listed else ticker


def build(aliases: Mapping[str, str], large: Collection[str]) -> CompanyTable:
    """The table from {registered name: ticker} and the large companies' tickers (shared/utils/market_cap.py, large_caps). Only a
    large company answers to a shortened name; with no size known, only registered names match."""
    listed = {str(t).upper() for t in aliases.values()}
    funds = {str(t).upper() for alias, t in aliases.items() if _FUND.search(str(alias).upper())}
    issuers: Dict[str, str] = {}
    in_full: Dict[str, str] = {}                  # "NEWS CORP", "BLOCK INC": an everyday word is a name again beside its legal ending
    # Large companies first, so a name two issuers share goes to the one a headline means.
    for alias, raw in sorted(aliases.items(), key=lambda kv: (_common_share(str(kv[1]).upper(), listed) not in large, len(kv[1]), kv[1], kv[0])):
        ticker = str(raw).upper()
        if ticker in funds and ticker not in large:
            continue
        spellings = _registered(str(alias))
        if spellings:
            issuers.setdefault(spellings[-1], _common_share(ticker, listed))
        for spelling in spellings[:-1]:
            in_full.setdefault(spelling, _common_share(ticker, listed))

    beginnings: Dict[str, Set[str]] = {}
    for name, ticker in issuers.items():
        words = name.split()
        for i in range(1, len(words)):
            beginnings.setdefault(" ".join(words[:i]), set()).add(ticker)

    names: Dict[str, str] = {n: t for n, t in in_full.items() if " " in n}
    for name, ticker in issuers.items():
        if _identifies(name):
            names.setdefault(name, ticker)
    for name, ticker in issuers.items():
        words = name.split()
        if ticker in large:
            for i in range(1, len(words)):
                short = " ".join(words[:i])
                rivals = beginnings[short] | ({issuers[short]} if short in issuers else set())
                # The only large company whose name begins this way ("Honeywell", "Vertex", though Vertex Inc. is a small one).
                if {t for t in rivals if t in large} == {ticker} and words[i - 1] not in _LEGAL and _identifies(short):
                    names[short] = ticker
        turned = _first_name_first(words)
        if turned and _identifies(turned):
            names.setdefault(turned, ticker)
    curated = {**COMMON_COMPANY_NAMES, **HEADLINE_COMPANIES, **EXCEPTIONS}
    names.update({_registered(n)[-1]: t for n, t in curated.items()})
    # A share class as the platform writes it: the SEC's BRK-B is BRK.B.
    names = {n: _SHARE_CLASS.sub(r".\1", t) for n, t in names.items()}
    return CompanyTable(names=names, tickers=frozenset(listed))


def _identifies(name: str) -> bool:
    """Whether a name on its own points at one company rather than a place, a commodity or a word."""
    if is_place_or_commodity(name.lower()) or name in _NOT_A_COMPANY:
        return False
    return " " in name or (len(name) >= 3 and not name.isdigit() and name not in _NOT_ALONE | _GIVEN_NAMES)


def _first_name_first(words: List[str]) -> str:
    """EDGAR files a company named after a person surname first: "SCHWAB CHARLES", "PRICE T ROWE", "HUNT JB TRANSPORT SERVICES"."""
    if len(words) < 2 or words[1] in _LEGAL or not (len(words[1]) <= 2 or words[1] in _GIVEN_NAMES):
        return ""
    if len(words) == 3 and len(words[1]) == 1:
        return " ".join(words[1:] + words[:1])          # one initial and a middle name: T ROWE PRICE
    return f"{words[1]} {words[0]}"


def companies_in(headline: str, table: CompanyTable) -> List[Tuple[str, str]]:
    """(ticker, the words that named it) for each listed company the headline names, in order, the longest name first at each place.

    A name counts only where every word of it has its capital. A bank quoted about somebody else, and "price target" or "Apple cider", are
    refused as they are today (shared/utils/entity_primary.py).
    """
    text = fold(strip_wire_tags(headline))
    found: Dict[str, str] = {}
    for m in _EXPLICIT.finditer(text):
        ticker = next(g for g in m.groups() if g)
        if ticker in table.tickers:
            found.setdefault(ticker, m.group(0))
    words = _words(text)
    long = [w for w in words if len(w.joined) > 3]
    # In a headline written with every word in capitals, a capital before a name says nothing about it.
    all_capitals = sum(w.named for w in long) > 0.7 * len(long)
    i = 0
    while i < len(words):
        step = 1
        for size in range(min(MAX_WORDS, len(words) - i), 0, -1):
            run = words[i:i + size]
            if not all(w.named or w.joined in _JOINERS for w in run):
                continue
            head = [w.joined for w in run[:-1]]
            name = next((n for n in (" ".join(head + [run[-1].joined]), " ".join([w.bare for w in run])) if n in table.names), None)
            if name is None or (size == 1 and not all_capitals and _is_surname(words, i, text)):
                continue
            ticker, start, end = table.names[name], run[0].start, run[-1].end
            step = size
            if not any(a <= start and start + len(name) <= b for a, b in refused_spans(text, name, ticker)):
                found.setdefault(ticker, text[start:end])
            break
        i += step
    return list(found.items())


def _is_surname(words: List[_Word], i: int, text: str) -> bool:
    """Whether a one-word name follows straight after a capitalised word that is no everyday one: "Satoshi Nakamoto" is not Nakamoto Inc.
    The first word of a headline is capitalised whatever it is, so it decides nothing."""
    if i < 2 or not words[i - 1].named or text[words[i - 1].end:words[i].start] != " ":
        return False
    return words[i - 1].joined.lower() not in _WORDS


__all__ = ["CompanyTable", "EXCEPTIONS", "build", "companies_in", "fold"]
