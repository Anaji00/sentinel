"""
shared/utils/delisting_coverage_stock.py

Pure rules of Probe 3 ("Delisted coverage pre-registration - 4 Dec.md"): which departures removed a company's stock, and which symbol its last
annual report states. No I/O. The covering test and the bars stay in `delisting_coverage`.
"""
from __future__ import annotations

import html
import re
from datetime import date, timedelta
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

from shared.utils.delisting_coverage import ANNUAL_FORMS, ANNUAL_WITHIN, DELIST_FORMS, FilingPage

REMOVAL_WITHIN = timedelta(days=30)
BLANK_CHECK_SIC = "6770"
MAX_DOCUMENT_SYMBOLS = 3

_CLASS_TAG = re.compile(r"<descriptionClassSecurity>(.*?)</descriptionClassSecurity>", re.S | re.I)
_CLAUSE_BREAK = re.compile(r",|;|\band\b", re.I)
_EQUITY = re.compile(r"\b(common stock|common shares?|ordinary shares?|american depositary|capital stock|common units?|"
                     r"shares? of beneficial interest|class [abc] (?:stock|shares?))", re.I)
_NOT_EQUITY = re.compile(r"\b(warrants?|rights?|notes?|debentures?|preferred|convertible)\b", re.I)
_PHRASE = re.compile(r"(?i:under\s+the\s+(?:(?:ticker|trading|stock)\s+)?symbols?)\s*:?\s*[\"'“‘]?\s*([A-Z]{1,5}(?:\.[A-Z])?)(?![A-Za-z0-9])")
_XBRL = re.compile(r"name=[\"']dei:TradingSymbol[\"'][^>]*>(?:\s*<[^>]+>)*\s*([A-Z]{1,5}(?:\.[A-Z])?)\s*<")
_TAG = re.compile(r"<[^>]+>")
_SPACE = re.compile(r"\s+")


class AnnualPage(FilingPage):
    """A submissions page with the accession numbers needed to open a filing."""
    accessionNumber: List[str] = []


def parse_removals(lines: Iterable[str]) -> Iterator[Tuple[int, date, str]]:
    """(cik, filed, file path) of every Form 25 / 25-NSE row of an EDGAR `master` index."""
    for line in lines:
        parts = line.rstrip("\r\n").split("|")
        if len(parts) != 5 or not parts[0].isdigit() or parts[2].strip() not in DELIST_FORMS:
            continue
        try:
            filed = date.fromisoformat(parts[3])
        except ValueError:
            continue
        yield int(parts[0]), filed, parts[4].strip()


def removals_near(rows: Dict[int, List[Tuple[date, str]]], cik: int, day: date) -> List[str]:
    """The removal filings of a company in the 30 days up to and including its departure day."""
    return sorted({path for filed, path in rows.get(cik, ()) if day - REMOVAL_WITHIN <= filed <= day})


def class_descriptions(filing_text: str) -> List[str]:
    found = (_SPACE.sub(" ", html.unescape(_TAG.sub(" ", m))).strip() for m in _CLASS_TAG.findall(filing_text))
    return [d for d in found if d]


def has_equity_clause(description: str) -> bool:
    return any(_EQUITY.search(c) and not _NOT_EQUITY.search(c) for c in _CLAUSE_BREAK.split(description))


def classify_departure(descriptions: List[str], sic: Optional[str]) -> str:
    """"equity" or "unstated" stay in the stock denominator; "not_equity" and "blank_check" are dropped."""
    if str(sic or "") == BLANK_CHECK_SIC:
        return "blank_check"
    if not descriptions:
        return "unstated"
    return "equity" if any(has_equity_clause(d) for d in descriptions) else "not_equity"


def is_stock(kind: str) -> bool:
    return kind in ("equity", "unstated")


def latest_annual(pages: Iterable[AnnualPage], departure_day: date) -> Optional[Tuple[str, str, str]]:
    """(filed, accession, main document) of the latest annual report in the 730 days up to the departure."""
    found = [(filed, accession, document)
             for page in pages
             for form, filed, accession, document in zip(page.form, page.filingDate, page.accessionNumber, page.primaryDocument)
             if form in ANNUAL_FORMS and accession and document
             and departure_day - ANNUAL_WITHIN <= date.fromisoformat(filed) <= departure_day]
    return max(found) if found else None


def document_symbols(document: str) -> List[str]:
    """Symbols an annual report states, tagged field first, then the listing phrase in reading order; at most three distinct."""
    plain = _SPACE.sub(" ", html.unescape(_TAG.sub(" ", document)))
    seen: List[str] = []
    for symbol in _XBRL.findall(document) + _PHRASE.findall(plain):
        if symbol not in seen:
            seen.append(symbol)
    return seen[:MAX_DOCUMENT_SYMBOLS]


def new_symbols(document_found: Iterable[str], known: Set[str]) -> Set[str]:
    return {s for s in document_found if s not in known}


__all__ = ["AnnualPage", "BLANK_CHECK_SIC", "class_descriptions", "classify_departure", "document_symbols", "has_equity_clause",
           "is_stock", "latest_annual", "new_symbols", "parse_removals", "removals_near"]
