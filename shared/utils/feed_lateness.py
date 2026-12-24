"""How late each feed is when it is working normally, and whether a late event is that delay or a backlog. Pure.

One 15-minute age limit for every feed refused what two feeds always send late: options trades come from Alpaca's free feed 15 minutes
after the trade, and blocks outside market hours are read 16 minutes after. On synthetic arrivals 72 of 10,000 options prints and none
of 10,000 such blocks passed (24 Dec 2026). A backlog is told apart by when the event reached the platform: a delayed feed is old when
it arrives and is processed at once, a backlog arrived long ago."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Optional

# Seconds between the trade and the earliest it can be collected (collector-tradfi OPTION_FEED_DELAY_SEC, block_prints.SIP_DELAY).
FEED_DELAY_SEC: Dict[str, int] = {
    "alpaca_options": 15 * 60,
    "alpaca_extended_hours": 16 * 60,
}


def feed_delay(source: Optional[str]) -> int:
    return FEED_DELAY_SEC.get(str(source or ""), 0)


def _age_sec(when: Any, now: datetime) -> Optional[float]:
    if not isinstance(when, datetime):
        return None
    return (now - (when if when.tzinfo else when.replace(tzinfo=timezone.utc))).total_seconds()


def late_by_design(source: Optional[str], occurred_at: Any, collected_at: Any, max_age_sec: int, now: Optional[datetime] = None) -> bool:
    """Whether an event past `max_age_sec` is only its feed's normal delay: no older than the delay allows, and here for less than
    `max_age_sec`. False when either time is unreadable."""
    delay = feed_delay(source)
    if not delay:
        return False
    now = now or datetime.now(timezone.utc)
    age, waited = _age_sec(occurred_at, now), _age_sec(collected_at, now)
    return age is not None and waited is not None and age <= max_age_sec + delay and waited <= max_age_sec


def admitted_sql(max_age_sec: int, late_feeds: bool) -> str:
    """The same limit as a condition on the events table: whether a stored event reached the platform in time to be correlated."""
    limit = str(int(max_age_sec))
    if late_feeds:
        cases = " ".join(f"WHEN '{source}' THEN {int(max_age_sec) + delay}" for source, delay in sorted(FEED_DELAY_SEC.items()))
        limit = f"CASE source {cases} ELSE {int(max_age_sec)} END"
    return f"collected_at - occurred_at <= make_interval(secs => {limit})"


__all__ = ["FEED_DELAY_SEC", "admitted_sql", "feed_delay", "late_by_design"]
