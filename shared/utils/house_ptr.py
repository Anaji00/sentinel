"""A House member's stock trade report (periodic transaction report): one row per transaction from the text of its PDF.

The layout is the Clerk's own form, checked on filings of 2025 and 2026. The asset can wrap over several lines; the transaction always reads type,
two dates, amount; notes follow it:

    SP Alphabet Inc. - Class A Common
    Stock (GOOGL) [OP]
    P 01/14/2025 01/14/2025 $250,001 -
    $500,000
    F S: New
    D: Purchased 50 call options with a strike price of $150 ...

A report filed on paper is a picture and has no text at all."""
from __future__ import annotations

import io
import re
from typing import List, NamedTuple, Optional

from shared.utils import collection_switches

# A paper filing scanned at high resolution is several MB, and the collector has 160 MB in all.
MAX_PDF_BYTES = 8_000_000
MAX_PAGES = 60
# The form's codes for a listed share and an exchange-traded fund. An option, a bond or a private holding is not a trade in the stock itself.
STOCK_TYPES = ("ST", "EF")
OPTION_TYPE = "OP"
UNKNOWN_TYPE = "??"             # the form gave no code; never NULL, which marks a row this reader did not write
NEW_STATUS = "new"              # the form's status of a transaction reported for the first time

_SIDES = {"P": "buy", "S": "sell", "E": "exchange"}
_DATE = r"\d{1,2}/\d{1,2}/\d{4}"
# Type, transaction date, notification date, then a range, an "Over" category or an exact sum.
_TRANSACTION = re.compile(
    rf"(?<![A-Za-z0-9])(?P<side>[PSE])(?:\s*\((?:partial|full)\))?\s+(?P<traded>{_DATE})\s+(?P<notified>{_DATE})\s+"
    r"(?P<amount>\$[\d,.]+(?:\s*[-\u2013]\s*\$[\d,.]+)?|(?:Spouse/DC\s+)?Over\s+\$[\d,.]+)")
_TICKER = re.compile(r"\(([A-Z]{1,5}(?:[./][A-Z]{1,2})?)\)")
_TYPE = re.compile(r"\[([A-Z0-9]{2})\]")
# The form writes the asset as "Name (TICKER) [ST]". A ticker anywhere else belongs to a note that wrapped down from the transaction above.
_NAMED = re.compile(_TICKER.pattern + r"\s*(?:" + _TYPE.pattern + r"\s*)?$")
_STATUS = re.compile(r"^\s*(?:F\s*S|Filing Status)\s*:\s*([A-Za-z]+)", re.MULTILINE | re.IGNORECASE)
# "F S: New", "S O: Brokerage", "D: ..." as the PDF gives them, or in full. They end the transaction above.
_NOTE = re.compile(r"^\s*(?:F\s*S|S\s*O|D|L|C|S|Filing Status|Subholding Of|Description|Location|Comments?)\s*:\s*(.*)$", re.IGNORECASE)
_DESCRIPTION = re.compile(r"^\s*D(?:escription)?\s*:\s*(.+)$", re.MULTILINE)
_HEADER = re.compile(r"^\s*(?:Filing ID\b.*|ID Owner Asset.*|Type|Date(?: Notification)?|Amount Cap\.|Gains >|\$200\?|gfedcb?)\s*$")
# Some members file an option under the share's own code and say so only in the words. Shares got by exercising one are shares.
_OPTION_WORDS = re.compile(r"\b(?:calls?|puts?)\s+(?:\w+\s+)?options?\b|\b(?:calls|puts)\b|\bstrike\s+price\b|\boptions?\s+contracts?\b", re.IGNORECASE)
_EXERCISED = re.compile(r"\b(?:exercis|assign)", re.IGNORECASE)
_OWNER = re.compile(r"^(?:SP|JT|DC)\s+")


class HouseTrade(NamedTuple):
    number: int                 # its place in the report, counting assets without a ticker
    ticker: Optional[str]
    asset: str
    asset_type: str
    side: str
    traded: str
    amount: str
    note: Optional[str]
    status: Optional[str]       # the form's filing status in lower case; None when it gave none
    stray_ticker: bool          # a ticker stood in the text but not where the form puts the asset's own


def pdf_text(pdf_bytes: bytes) -> str:
    """The report's text, "" for a scanned one. Raises on a damaged file or one too large to read here."""
    from pypdf import PdfReader     # 7 MB of modules, needed twice a day by one collector

    if len(pdf_bytes) > MAX_PDF_BYTES:
        raise ValueError(f"{len(pdf_bytes)} bytes is more than this reader takes")
    pages = PdfReader(io.BytesIO(pdf_bytes)).pages
    if len(pages) > MAX_PAGES:
        raise ValueError(f"{len(pages)} pages is more than this reader takes")
    # The form's small capitals come out as null characters, which Postgres refuses in text.
    return "\n".join(page.extract_text() or "" for page in pages).replace("\x00", "")


def _asset_block(text: str) -> str:
    """The lines of one asset, without the notes of the transaction above it or a repeated page heading."""
    lines: List[str] = []
    for line in text.splitlines():
        if _NOTE.match(line) or _HEADER.match(line):
            lines = []
        elif _OWNER.match(line.strip()):
            lines = [line.strip()]
        elif line.strip():
            lines.append(line.strip())
    return " ".join(lines)


def _description(after: str) -> str:
    """The note on a transaction, with the lines it wrapped onto: those that follow until one ends the sentence or begins something else."""
    found = _DESCRIPTION.search(after)
    if not found:
        return ""
    lines = [found.group(1).strip()]
    for line in after[found.end():].splitlines()[1:]:
        if lines[-1].endswith(".") or not line.strip() or any(p.search(line) for p in (_NOTE, _HEADER, _TICKER, _TYPE)) or _OWNER.match(line.strip()):
            break
        lines.append(line.strip())
    return " ".join(lines)


def _kind(code: str, asset: str, note: str) -> str:
    """The form's code, but OPTION_TYPE for a trade coded as the stock whose own words say it was in an option on it."""
    words = note if code == "EF" else f"{asset} {note}"        # a fund that sells options is named for it
    return OPTION_TYPE if code in STOCK_TYPES and _OPTION_WORDS.search(words) and not _EXERCISED.search(words) else code


def parse_trades(text: str) -> List[HouseTrade]:
    out: List[HouseTrade] = []
    found = list(_TRANSACTION.finditer(text))
    for i, m in enumerate(found):
        block = _asset_block(text[found[i - 1].end() if i else 0:m.start()])
        named, types = _NAMED.search(block), list(_TYPE.finditer(block))
        end = named.start() if named else types[-1].start() if types else len(block)
        # A long note above can wrap into this block where there is no owner code; the last 120 characters hold the asset.
        asset = block[:end].strip()[-120:]
        after = text[m.end():found[i + 1].start() if i + 1 < len(found) else len(text)]
        described, status = _DESCRIPTION.search(after), _STATUS.search(after)
        out.append(HouseTrade(
            number=i + 1, ticker=named.group(1).replace("/", ".") if named else None, asset=_OWNER.sub("", asset),
            asset_type=_kind(types[-1].group(1) if types else UNKNOWN_TYPE, asset, _description(after)), side=_SIDES[m.group("side")], traded=m.group("traded"),
            amount=re.sub(r"\s+", " ", m.group("amount")), note=described.group(1).strip() if described else None,
            status=status.group(1).lower() if status else None, stray_ticker=named is None and _TICKER.search(block) is not None))
    return out


def live_rows_sql() -> str:
    """Which congress_trades rows may reach alerts, patterns, the company graph and the agents, as a condition on asset_type.

    NULL marks a row that did not come from this reader. A corrected transaction is left out: the report it corrects already counted it. With HOUSE_TRADES_LIVE=0 those are the only ones used, as before 25 Dec 2026."""
    if not collection_switches.on(collection_switches.HOUSE_TRADES_LIVE):
        return "asset_type IS NULL"
    kinds = ", ".join(f"'{t}'" for t in STOCK_TYPES)
    return f"(asset_type IS NULL OR (asset_type IN ({kinds}) AND coalesce(filing_status, '{NEW_STATUS}') = '{NEW_STATUS}'))"


__all__ = ["HouseTrade", "MAX_PAGES", "MAX_PDF_BYTES", "NEW_STATUS", "OPTION_TYPE", "STOCK_TYPES", "UNKNOWN_TYPE", "live_rows_sql", "parse_trades", "pdf_text"]
