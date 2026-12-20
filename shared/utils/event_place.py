"""A country for events that carry none, from facts they already hold (17 December 2026, N13 and N14). Pure; no I/O.

13.1% of the week's events to 17 Dec had a place. Two cheap sources were unused:

- A company event (price anomaly, insider trade, block, options flow, filing) is about a stock whose SEC business address the
  morning page already reads (N3, `sentinel:everyday:hq`, US addresses only). The event gets that country, US.
- 813 headlines carried exactly one `subject:country:XX` tag and no place. The headline gets that country.

Only `country_code` is set. Not `region`, and not coordinates: the correlator joins events on `region` and on distance, and a
headquarters is not where a trade or a filing happened, so either would join a Houston company's insider trade to a ship near
Houston. Pass marks: reports/Expansion N11-N16 pre-registration - 17 Dec.md.
"""
from __future__ import annotations

from typing import Collection, Iterable, Optional

COMPANY_TYPES = frozenset({"market_anomaly", "insider_trade", "insider_cluster", "equity_block", "options_flow", "filing",
                           "earnings_report", "earnings_surprise", "earnings_reaction"})
_COMPANY_KINDS = frozenset({"instrument", "company"})
COUNTRY_TAG = "subject:country:"


def home_country(event_type: str, primary_type: Optional[str], primary_id: Optional[str], country_code: Optional[str],
                 home_tickers: Collection[str]) -> Optional[str]:
    """US for a company event whose stock has a US business address on file and which has no country yet; else None."""
    if country_code or event_type not in COMPANY_TYPES or str(primary_type or "").lower() not in _COMPANY_KINDS:
        return None
    ticker = str(primary_id or "").strip().upper()
    return "US" if ticker and ticker in home_tickers else None


def country_from_tags(event_type: str, tags: Iterable[str], country_code: Optional[str]) -> Optional[str]:
    """The one country a headline is tagged with, when it has exactly one and no country yet; else None."""
    if country_code or event_type != "headline":
        return None
    codes = {str(t)[len(COUNTRY_TAG):].upper() for t in tags or [] if str(t).startswith(COUNTRY_TAG)}
    if len(codes) != 1:
        return None
    code = codes.pop()
    return code if len(code) == 2 and code.isalpha() else None


__all__ = ["COMPANY_TYPES", "COUNTRY_TAG", "country_from_tags", "home_country"]
