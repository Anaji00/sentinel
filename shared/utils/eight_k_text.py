"""What an 8-K says, cut from its documents. Pure; services/collector-filings/eight_k_text.py fetches and stores.

The live feed carries an 8-K's item numbers only, so "5.02: Departure of Directors" reads the same for a retirement and a sudden resignation. The filing's
own words are in two documents: the 8-K, one passage under each item heading, and usually a press release as exhibit 99.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils.filing_extract import text_of
from shared.utils.filing_items import normalise
from shared.utils.untrusted_text import sanitize_untrusted

PENDING, STORED, NO_TEXT, PARKED, NOT_PRICED = "pending", "stored", "no_text", "parked", "not_priced"

MAX_ITEM_CHARS = 4_000
MAX_RELEASE_CHARS = 12_000
MIN_CHARS = 40                       # a heading with nothing under it
MAX_ATTEMPTS = 4
FIRST_RETRY = timedelta(minutes=5)   # then 15 and 45: the document list can trail the feed by a few minutes
EXHIBITS = "9.01"                    # the list of exhibits, never a passage

_HEADING = re.compile(r"\bitem\s+(\d{1,2}\.\d{2})\b", re.I)
# "as described in Item 2.02 of this report" mentions an item; it does not open one.
_MENTION = re.compile(r"\b(?:in|of|under|to|and|or|by|this|that|with|see|per|from|the|for)\s*[\"'“‘(]*$", re.I)
_END = re.compile(r"\bSIGNATURES?\b|\bPursuant to the requirements of the Securities Exchange Act\b")


def _clip(text: str, limit: int) -> str:
    return sanitize_untrusted(text.strip(" .|:-–—"), max_chars=limit)


def item_passages(document: str, items: Iterable[object]) -> Dict[str, str]:
    """{item number: the text under its heading} for the items the filing was made under, the list of exhibits left out."""
    text = text_of(document)
    wanted = {n for i in items if (n := normalise(i))}
    heads = [m for m in _HEADING.finditer(text) if not _MENTION.search(text[max(0, m.start() - 12):m.start()])
             and (not wanted or normalise(m.group(1)) in wanted)]
    out: Dict[str, str] = {}
    for k, m in enumerate(heads):
        item = normalise(m.group(1))
        body = text[m.end():heads[k + 1].start() if k + 1 < len(heads) else len(text)]
        end = _END.search(body)
        passage = _clip(body[:end.start()] if end else body, MAX_ITEM_CHARS)
        if item != EXHIBITS and len(passage) >= MIN_CHARS and len(passage) > len(out.get(item, "")):
            out[item] = passage
    return out


def release_text(document: str) -> Tuple[Optional[str], bool]:
    """(the press release's opening, whether it was cut)."""
    text = text_of(document)
    if len(text) < MIN_CHARS:
        return None, False
    return _clip(text, MAX_RELEASE_CHARS), len(text) > MAX_RELEASE_CHARS


def after_failure(attempts: int, now: datetime) -> Tuple[str, datetime]:
    """(status, when to try again) after the `attempts`-th failed read."""
    if attempts >= MAX_ATTEMPTS:
        return PARKED, now
    return PENDING, now + FIRST_RETRY * 3 ** (attempts - 1)


def price_symbols(ticker: str) -> List[str]:
    """The registry writes a share class as BRK-B and the price tables as BRK.B."""
    return sorted({ticker, ticker.replace("-", ".")})


def new_filings(records: Iterable[Mapping[str, object]], cik_ticker: Mapping[str, str]) -> List[Tuple[str, str, Mapping[str, object]]]:
    """(cik, ticker, record) for the 8-Ks of listed companies, by company number."""
    out = []
    for r in records:
        cik = str(r.get("cik") or "").lstrip("0")
        if str(r.get("form") or "").startswith("8-K") and (ticker := cik_ticker.get(cik)):
            out.append((cik, ticker, r))
    return out


__all__ = ["MAX_ATTEMPTS", "NOT_PRICED", "NO_TEXT", "PARKED", "PENDING", "STORED", "after_failure", "item_passages", "new_filings", "price_symbols",
           "release_text"]
