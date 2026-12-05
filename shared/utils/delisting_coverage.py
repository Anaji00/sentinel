"""
shared/utils/delisting_coverage.py

Pure pieces of the delisted-company coverage probe ("Delisted coverage pre-registration - 4 Dec.md"): which companies left a US exchange
according to EDGAR's indexes, which free symbol each one had, and whether a bar series ends where the departure says it should. No I/O.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Dict, Iterable, Iterator, List, Mapping, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict

from shared.utils.asset_universe import LISTED_EXCHANGES, classify

DELIST_FORMS = frozenset({"25", "25-NSE"})
ANNUAL_FORMS = frozenset({"10-K", "20-F", "40-F"})
FIRST_DEPARTURE = date(2016, 1, 1)
LAST_DEPARTURE = date(2026, 8, 31)
ANNUAL_WITHIN = timedelta(days=730)
LISTED_TODAY = frozenset({"NYSE", "NASDAQ", "CBOE"})
PLACEBO_MONTHS = 24

# Registered bars.
YEARS = tuple(range(2018, 2026))
MAX_PLACEBO = 0.05
MIN_COVERAGE = 0.70
MIN_YEAR_COVERAGE = 0.55
MIN_NEW = 100
MIN_NEW_SHARE = 0.05

_STATE = re.compile(r"[\\/]\s*[A-Z]{2,4}\s*[\\/]?\s*$")
_DESCRIPTOR = re.compile(r"\b(COMMON STOCK|COMMON SHARES?|CLASS [A-Z]\b|ORDINARY SHARES?|AMERICAN DEPOSITARY|DEPOSITARY SHARES?|"
                         r"SHARES OF BENEFICIAL|UNITS? REPRESENTING)")
_SUFFIXES = frozenset("INC INCORPORATED CORP CORPORATION CO COMPANY LTD LIMITED PLC LP LLC LLP SA NV AG SE THE NEW".split())
_SYMBOL = re.compile(r"^[A-Z]{1,5}(\.[A-Z]{1,2})?$")
_DOCUMENT = re.compile(r"^([a-z]{1,5})[-_](?:10[kq][-_])?(?:19|20)\d{6}(?:x10[kq])?\.htm$")
SYMBOL_FORMS = frozenset({"10-K", "10-Q", "20-F", "40-F"})


class AssetRow(BaseModel):
    """The fields of an Alpaca asset the probe reads."""
    model_config = ConfigDict(extra="ignore")
    symbol: str
    name: Optional[str] = None
    exchange: Optional[str] = None


@dataclass(frozen=True)
class Departure:
    cik: int
    day: date                        # the latest Form 25
    names: Tuple[str, ...]


def name_key(name: str) -> str:
    """One fixed reduction of a company or security name, matched on equality only."""
    n = str(name or "").upper().strip()
    n = _STATE.sub("", n)
    cut = _DESCRIPTOR.search(n)
    if cut:
        n = n[: cut.start()]
    n = n.replace("&", " AND ")
    n = re.sub(r"['.]", "", n)               # "N.V." and "O'REILLY" keep their letters together
    tokens = [t for t in re.split(r"[^A-Z0-9]+", n) if t and t not in _SUFFIXES]
    return " ".join(tokens)


def parse_master(lines: Iterable[str]) -> Iterator[Tuple[int, str, str, date]]:
    """(cik, company name, form, filed) from an EDGAR `master` index; the header and anything malformed are passed over."""
    for line in lines:
        parts = line.rstrip("\r\n").split("|")
        if len(parts) != 5 or not parts[0].isdigit():
            continue
        try:
            filed = date.fromisoformat(parts[3])
        except ValueError:
            continue
        yield int(parts[0]), parts[1].strip(), parts[2].strip(), filed


class FilingBook:
    """Collects what the departure rules need from index rows, one quarter at a time."""

    def __init__(self) -> None:
        self.names: Dict[int, Set[str]] = {}
        self.delisted: Dict[int, date] = {}
        self.annual: Dict[int, List[date]] = {}

    def add(self, rows: Iterable[Tuple[int, str, str, date]]) -> int:
        n = 0
        for cik, name, form, filed in rows:
            n += 1
            if name:
                self.names.setdefault(cik, set()).add(name)
            if form in DELIST_FORMS and FIRST_DEPARTURE <= filed <= LAST_DEPARTURE:
                self.delisted[cik] = max(filed, self.delisted.get(cik, filed))
            elif form in ANNUAL_FORMS:
                self.annual.setdefault(cik, []).append(filed)
        return n

    def operating(self) -> List[Departure]:
        """Companies with an annual report in the 730 days up to their latest Form 25."""
        return [Departure(cik, day, tuple(sorted(self.names.get(cik, ()))))
                for cik, day in sorted(self.delisted.items())
                if any(day - ANNUAL_WITHIN <= a <= day for a in self.annual.get(cik, ()))]


def listed_today(payload: Mapping[str, object]) -> Set[int]:
    """CIKs with an NYSE, Nasdaq or CBOE ticker in SEC's company_tickers_exchange.json ({"fields": [...], "data": [[...]]})."""
    fields = list(payload["fields"])                                      # type: ignore[arg-type]
    i_cik, i_exchange = fields.index("cik"), fields.index("exchange")
    return {int(row[i_cik]) for row in payload["data"]                    # type: ignore[union-attr]
            if str(row[i_exchange] or "").upper() in LISTED_TODAY}


def candidate_symbols(assets: Iterable[AssetRow]) -> Dict[str, Set[str]]:
    """name key -> symbols a departure of that name may have traded under: listed common stocks, and OTC bankruptcy Q symbols with their root."""
    out: Dict[str, Set[str]] = {}
    for a in assets:
        symbol, name = a.symbol.upper(), a.name or ""
        key = name_key(name)
        if not key or not _SYMBOL.match(symbol) or classify(name) != "stock":
            continue
        if a.exchange in LISTED_EXCHANGES:
            out.setdefault(key, set()).add(symbol)
        elif a.exchange == "OTC" and len(symbol) == 5 and symbol.endswith("Q"):
            out.setdefault(key, set()).update({symbol, symbol[:-1]})
    return out


class FilingPage(BaseModel):
    """The columns of one page of SEC's submissions record that name a filing."""
    model_config = ConfigDict(extra="ignore")
    form: List[str] = []
    filingDate: List[str] = []
    primaryDocument: List[str] = []


def filing_symbols(page: FilingPage, departure_day: date) -> Tuple[Set[str], bool]:
    """(symbols named by the document names, whether the page held any periodic report in the 730 days up to the departure)."""
    found: Set[str] = set()
    seen = False
    for form, filed, document in zip(page.form, page.filingDate, page.primaryDocument):
        if form not in SYMBOL_FORMS or not departure_day - ANNUAL_WITHIN <= date.fromisoformat(filed) <= departure_day:
            continue
        seen = True
        hit = _DOCUMENT.match(document.lower())
        if hit:
            found.add(hit.group(1).upper())
    return found, seen


def listed_symbols(tickers: Iterable[object]) -> Set[str]:
    return {str(t).upper() for t in tickers if t and _SYMBOL.match(str(t).upper())}


def match(departure: Departure, candidates: Mapping[str, Set[str]]) -> Set[str]:
    found: Set[str] = set()
    for name in departure.names:
        found |= candidates.get(name_key(name), set())
    return found


def month_index(day: date) -> int:
    return day.year * 12 + day.month - 1


def covers(months: Set[int], departure_month: int) -> bool:
    """At least 12 months of bars before the departure month, a bar in it or one of the two before, and none from the 4th to the 12th after."""
    return (sum(1 for m in months if m < departure_month) >= 12
            and any(m in months for m in (departure_month, departure_month - 1, departure_month - 2))
            and not any(departure_month + k in months for k in range(4, 13)))


@dataclass(frozen=True)
class Result:
    departure: Departure
    symbols: Tuple[str, ...]
    stored: Optional[str]            # the symbol whose stored bars cover it
    obtainable: Optional[str]        # the symbol whose fetched bars cover it
    placebo: bool


def assess(departure: Departure, symbols: Set[str], stored: Mapping[str, Set[int]],
           fetched: Mapping[Tuple[str, int], Set[int]]) -> Result:
    """`fetched` is keyed by (symbol, departure cik) because a reused symbol is asked as of each departure."""
    month = month_index(departure.day)
    ordered = tuple(sorted(symbols))
    held = next((s for s in ordered if covers(stored.get(s, set()), month)), None)
    got = next((s for s in ordered if covers(fetched.get((s, departure.cik), set()), month)), None)
    earlier = month - PLACEBO_MONTHS
    placebo = any(covers(stored.get(s, set()), earlier) or covers(fetched.get((s, departure.cik), set()), earlier) for s in ordered)
    return Result(departure, ordered, held, got, placebo)


def summarise(results: List[Result]) -> Dict[str, object]:
    """Counts, yearly coverage and the registered verdict. Yearly figures and every bar use departure years 2018 to 2025."""
    window = [r for r in results if r.departure.day.year in YEARS]
    total = len(window)
    covered = [r for r in window if r.stored or r.obtainable]
    new = [r for r in window if r.obtainable and not r.stored]
    by_year: Dict[int, Dict[str, float]] = {}
    for year in YEARS:
        rows = [r for r in window if r.departure.day.year == year]
        n = len(rows)
        by_year[year] = {"departures": n, "matched": sum(1 for r in rows if r.symbols), "stored": sum(1 for r in rows if r.stored),
                         "new": sum(1 for r in rows if r.obtainable and not r.stored),
                         "coverage": (sum(1 for r in rows if r.stored or r.obtainable) / n) if n else 0.0}
    share = lambda k: k / total if total else 0.0                         # noqa: E731
    placebo = share(sum(1 for r in window if r.placebo))
    reliable = total > 0 and placebo < MAX_PLACEBO
    enough = share(len(covered)) >= MIN_COVERAGE and all(y["coverage"] >= MIN_YEAR_COVERAGE for y in by_year.values())
    something = len(new) >= MIN_NEW and share(len(new)) >= MIN_NEW_SHARE
    if not reliable:
        verdict = "probe unreliable: the placebo passed too often (or there was nothing to measure)"
    elif not enough:
        verdict = "free data cannot repair this history"
    elif not something:
        verdict = "the stored history already holds what free data has"
    else:
        verdict = "the rerun may proceed"
    return {"departures": total, "matched": sum(1 for r in window if r.symbols), "match_rate": share(sum(1 for r in window if r.symbols)),
            "stored": sum(1 for r in window if r.stored), "stored_coverage": share(sum(1 for r in window if r.stored)),
            "new": len(new), "new_share": share(len(new)), "coverage": share(len(covered)), "placebo": placebo, "by_year": by_year,
            "bars": {"reliable": reliable, "coverage": enough, "something_to_repair": something}, "verdict": verdict}


__all__ = ["ANNUAL_FORMS", "AssetRow", "DELIST_FORMS", "Departure", "FilingBook", "FilingPage", "PLACEBO_MONTHS", "Result", "SYMBOL_FORMS", "YEARS", "assess",
           "candidate_symbols", "covers", "filing_symbols", "listed_symbols", "listed_today", "match", "month_index", "name_key", "parse_master", "summarise"]
