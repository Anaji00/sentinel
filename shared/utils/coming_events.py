"""What is already on the calendar for an alert: its stocks' listed earnings dates and the next US rate decision.

Built 5 December 2026, for forward-looking scenarios. Rate-decision days were read on 5 December from
https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm (page dated 18 November 2026; it calls later meetings tentative). Pure; no I/O.
"""
from __future__ import annotations

from datetime import date
from typing import List, Mapping, Optional, Sequence, Tuple

DECISIONS: Tuple[date, ...] = (
    date(2026, 12, 9), date(2027, 1, 27), date(2027, 3, 17), date(2027, 4, 28), date(2027, 6, 9), date(2027, 7, 28), date(2027, 9, 15),
    date(2027, 10, 27), date(2027, 11, 17), date(2028, 1, 26),
)
AHEAD_DAYS = 14
EARNINGS_SHOWN = 4
HOURS = {"bmo": " before the open", "amc": " after the close", "during_market": " during the session"}


def next_decision(today: date) -> Optional[date]:
    """None once the listed days run out: the list then needs reading again."""
    return next((d for d in DECISIONS if d >= today), None)


def lines(stocks: Sequence[str], earnings: Mapping[str, Tuple[date, Optional[str]]], today: date) -> List[str]:
    """`earnings`: ticker -> (listed report date, bmo|amc|during_market|None)."""
    due = sorted((earnings[t][0], t) for t in dict.fromkeys(stocks) if t in earnings and 0 <= (earnings[t][0] - today).days <= AHEAD_DAYS)
    parts = [f"{t} reports {d:%d %b}{HOURS.get(earnings[t][1] or '', '')}" for d, t in due[:EARNINGS_SHOWN]]
    rate = next_decision(today)
    if rate is not None and (rate - today).days <= AHEAD_DAYS:
        parts.append(f"US rate decision {rate:%d %b}")
    return ["Coming up (listed dates): " + "; ".join(parts) + "."] if parts else []


__all__ = ["AHEAD_DAYS", "DECISIONS", "lines", "next_decision"]
