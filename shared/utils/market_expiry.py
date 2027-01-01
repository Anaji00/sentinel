"""Whether a prediction market's own deadline has passed (31 Dec 2026).

Trades on settled markets keep arriving for days. "Will AAPL dip to $332 by December 28", traded on 31 December, led a scenario as if it were open.
The deadline in the question comes first and the venue's resolution date second, because a venue moves or omits its date. A deadline lasts until
the end of that day in New York. A question with no readable date and no resolution date is taken as open.

Pure: text and dates in, a yes or no out.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Optional
from zoneinfo import ZoneInfo

from shared.utils.switches import EXPIRED_BETS_SET_OFF_NOTHING, set_on

NEW_YORK = ZoneInfo("America/New_York")
# A question that names no year is read as this year's or last year's day only this close after it: "by December 28", seen in February, can be
# next December's.
YEARLESS_DAYS = 45
_MONTHS = ("january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december")
_DEADLINE = re.compile(r"\b(?:by|before|on|through|until)\s+(?:the\s+end\s+of\s+)?(" + "|".join(_MONTHS) + r")\s+(\d{1,2})(?:st|nd|rd|th)?\b(?:,?\s+(20\d\d)\b)?", re.I)
_WEEK = re.compile(r"\bweek\s+of\s+(" + "|".join(_MONTHS) + r")\s+(\d{1,2})(?:st|nd|rd|th)?\b(?:,?\s+(20\d\d)\b)?", re.I)
_VENUE = re.compile(r"\b(?:polymarket|kalshi|betting odds|busy betting|big bet)\b", re.I)


def _day(year: int, month: int, day: int) -> Optional[date]:
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _week_end(found: re.Match, today: date) -> str:
    """"week of December 21" as "by December 27 2026", so a week that runs into the next year gets the right one."""
    month, day, year = _MONTHS.index(found.group(1).lower()) + 1, int(found.group(2)), found.group(3)
    starts = [_day(int(year), month, day)] if year else [_day(today.year, month, day), _day(today.year - 1, month, day)]
    near = [d for d in starts if d and (year or -YEARLESS_DAYS <= (today - d).days <= YEARLESS_DAYS + 6)]
    if not near:
        return found.group(0)
    end = near[0] + timedelta(days=6)
    return f"by {_MONTHS[end.month - 1]} {end.day} {end.year}"


def deadline(question: Any, today: date) -> Optional[date]:
    """The last deadline a market's question or slug names, or None when it names none that can be placed in a year."""
    text = str(question or "").replace("-", " ")
    if set_on(EXPIRED_BETS_SET_OFF_NOTHING):          # "the week of December 21" is over after the 27th
        text = _WEEK.sub(lambda m: _week_end(m, today), text)
    found = []
    for month, day, year in _DEADLINE.findall(text):
        m, d = _MONTHS.index(month.lower()) + 1, int(day)
        if year:
            found.append(_day(int(year), m, d))
            continue
        near = [x for x in (_day(today.year, m, d), _day(today.year - 1, m, d)) if x and 0 <= (today - x).days <= YEARLESS_DAYS]
        found.append(near[0] if near else None)
    return max(found) if found and all(found) else None


def _resolution_day(value: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(value or "")[:10])
    except ValueError:
        return None


def expired(question: Any, resolution_date: Any, now: datetime) -> bool:
    """True when the market's last day is over at `now`."""
    today = now.astimezone(NEW_YORK).date()
    last = deadline(question, today) or _resolution_day(resolution_date)
    return bool(last and last < today)


def event_expired(event: Optional[Mapping[str, Any]], now: datetime) -> bool:
    """`expired` for a stored event; False for anything that is not a prediction-market trade."""
    if not event or str(event.get("type") or "") != "prediction_market_trade":
        return False
    data = event.get("prediction_market_data") or {}
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            data = {}
    data = data if isinstance(data, Mapping) else {}
    return expired(data.get("question") or event.get("headline"), data.get("resolution_date"), now)


def sets_off_nothing(kind: str, question: Any, resolution_date: Any, now: datetime) -> bool:
    """Whether a trade is on a market that is over and EXPIRED_BETS_SET_OFF_NOTHING is on. Trades on settled markets keep arriving for days."""
    return kind == "prediction_market_trade" and set_on(EXPIRED_BETS_SET_OFF_NOTHING) and expired(question, resolution_date, now)


def trade_sets_off_nothing(event: Any, kind: str) -> bool:
    """`sets_off_nothing` for an event on its way through the rules, judged at the time of the trade."""
    data = getattr(event, "prediction_market_data", None)
    question = getattr(data, "question", None) or getattr(event, "headline", None)
    return sets_off_nothing(kind, question, getattr(data, "resolution_date", None), getattr(event, "occurred_at", None) or datetime.now(timezone.utc))


def alert_expired(domain: Any, subject: Any, headline: Any, now: datetime) -> bool:
    """Whether an alert is about a market that is over, by its subject (a slug) or, when it quotes a venue, its headline. A company's own news can say
    "by December 28" too, so other text is not read."""
    if str(domain or "").lower() != "prediction" and not _VENUE.search(str(headline or "")):
        return False
    return expired(subject, None, now) or expired(headline, None, now)


__all__ = ["NEW_YORK", "YEARLESS_DAYS", "alert_expired", "deadline", "event_expired", "expired", "sets_off_nothing",
           "trade_sets_off_nothing"]
