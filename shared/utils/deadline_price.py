"""Which stored price may settle a prediction at its own deadline. Pure; no I/O.

A call resolved late used whatever the price was when the resolver got round to it, so a 24-hour call could be graded on two days of movement (103 of 158 resolved
since 22 Nov 2026 were more than three hours late). A late call is settled on the price at its deadline instead, or not at all (owner, 26 Nov 2026).
Exchange holidays are not known here: a deadline after a holiday's 16:00 asks for a bar from that day, finds none and leaves the call unresolved, never mispriced.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from shared.utils.market_session import _HALF_DAY_CLOSE, _is_half_day, _is_market_holiday

# Within this of the deadline the live quote is the deadline price (the resolver sweeps every 15 minutes).
LATE_GRACE = timedelta(minutes=30)
# How old a bar may be against the moment it stands for.
MAX_BAR_AGE = timedelta(minutes=30)

_NY = ZoneInfo("America/New_York")
_OPEN = time(9, 30)
_CLOSE = time(16, 0)


def deadline_of(created: datetime, horizon_hours: float) -> datetime:
    """When the call's horizon ends, in UTC. A naive creation time is UTC."""
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return created + timedelta(hours=horizon_hours)


def is_late(deadline: datetime, now: datetime) -> bool:
    return now - deadline > LATE_GRACE


def oldest_benchmark_bar(when: datetime) -> datetime:
    """The earliest SPY bar time that can stand for the market at `when` (a call's creation). In a session the bar must be recent; otherwise it may be from
    just before the last session's close or later. It reads the exchange calendar (holidays and 13:00 closes), because a call made on a holiday is
    ordinary and must still find a benchmark."""
    local = when.astimezone(_NY)
    day = local.date()
    for _ in range(15):
        if day.weekday() < 5 and not _is_market_holiday(day):
            close = _HALF_DAY_CLOSE if _is_half_day(day) else _CLOSE
            if day == local.date() and _OPEN <= local.time() < close:
                return when - MAX_BAR_AGE
            if day < local.date() or local.time() >= close:
                return datetime.combine(day, close, tzinfo=_NY).astimezone(timezone.utc) - MAX_BAR_AGE
        day -= timedelta(days=1)
    return when - MAX_BAR_AGE          # no session in two weeks: the calendar is wrong, so ask for a recent bar


def oldest_acceptable_bar(deadline: datetime, continuous: bool) -> datetime:
    """The earliest bar time that can stand for the price at `deadline`.

    `continuous` is a market that never closes (crypto). Otherwise, inside a regular session the bar must be recent; outside one the price at the deadline is the
    last session's close, so the bar may be from just before that close or later (extended hours)."""
    if continuous:
        return deadline - MAX_BAR_AGE
    local = deadline.astimezone(_NY)
    if local.weekday() < 5 and _OPEN <= local.time() < _CLOSE:
        return deadline - MAX_BAR_AGE
    day = local.date()
    if local.weekday() >= 5 or local.time() < _OPEN:
        day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return datetime.combine(day, _CLOSE, tzinfo=_NY).astimezone(timezone.utc) - MAX_BAR_AGE


__all__ = ["LATE_GRACE", "MAX_BAR_AGE", "deadline_of", "is_late", "oldest_acceptable_bar", "oldest_benchmark_bar"]
