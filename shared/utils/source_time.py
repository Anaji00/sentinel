"""When a collected item happened, by the source's own word, and whether it is still news.

Several collectors stamped what they fetched with the moment they fetched it, so after an outage, or on a first run, old posts and months-old rules
read as breaking and were joined to today's prices. `resolve` gives one answer for every collector: the source's time when it has a usable one,
collection time otherwise, with the basis named so a reader can tell the two apart, and a flag for items past the source's live limit. Pure.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, Optional

FUTURE_SLACK = timedelta(minutes=5)
SOURCE, SOURCE_DAY, OBSERVED = "source", "source_day", "observed"

# How old an item may be and still be published live. Past this it is counted and set aside.
LIVE_LIMIT: Dict[str, timedelta] = {
    "telegram": timedelta(days=2),
    "federal_register": timedelta(days=14),
    "news": timedelta(days=30),         # the URL list forgets after thirty days, so an older item would return every month
}


@dataclass(frozen=True)
class Stamp:
    at: datetime
    basis: str          # SOURCE, SOURCE_DAY (a date with no time) or OBSERVED (no usable time from the source)
    stale: bool = False

    @property
    def known(self) -> bool:
        return self.basis != OBSERVED


def _instant(raw: Any) -> Optional[datetime]:
    if isinstance(raw, datetime):
        ts = raw
    else:
        try:
            ts = datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    return (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def _day(raw: Any) -> Optional[date]:
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    text = str(raw or "").strip()
    if len(text) != 10:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def resolve(now: datetime, *candidates: Any, limit: Optional[timedelta] = None) -> Stamp:
    """The first usable candidate wins. A bare date that is today's is stamped at collection time, the closest known moment; an earlier date at
    noon UTC of that day. A time in the future is not usable."""
    for raw in candidates:
        if raw is None or raw == "":
            continue
        day = _day(raw)
        if day is not None:
            if day > now.date():
                continue
            if day == now.date():
                return Stamp(now, SOURCE_DAY)
            at = datetime.combine(day, time(12), tzinfo=timezone.utc)
            return Stamp(at, SOURCE_DAY, limit is not None and at < now - limit)
        ts = _instant(raw)
        if ts is None or ts > now + FUTURE_SLACK:
            continue
        return Stamp(min(ts, now), SOURCE, limit is not None and ts < now - limit)
    return Stamp(now, OBSERVED)


__all__ = ["LIVE_LIMIT", "OBSERVED", "SOURCE", "SOURCE_DAY", "Stamp", "resolve"]
