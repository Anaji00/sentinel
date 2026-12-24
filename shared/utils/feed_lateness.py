"""How late each feed is when it is working normally, and whether a late event is that delay or a backlog. Pure.

One 15-minute age limit for every feed refused what two feeds always send late: options trades come from Alpaca's free feed 15 minutes
after the trade, and blocks outside market hours are read 16 minutes after. On synthetic arrivals 72 of 10,000 options prints and none
of 10,000 such blocks passed (24 Dec 2026). A backlog is told apart by when the event reached the platform: a delayed feed is old when
it arrives and is processed at once, a backlog arrived long ago.

A third kind carries a date and no time: accounting red flags are stamped midnight of the filing day, so every one looked at least hours
old. `known_at` gives such an event the time it reached the platform, which is the earliest anyone here could have known it."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional

# Seconds between the trade and the earliest it can be collected (collector-tradfi OPTION_FEED_DELAY_SEC, block_prints.SIP_DELAY).
FEED_DELAY_SEC: Dict[str, int] = {
    "alpaca_options": 15 * 60,
    "alpaca_extended_hours": 16 * 60,
}
# The radar's minute bars, up to thirty minutes old when read (collector-radar MAX_LIVE_BAR_AGE). Apart, because they have a switch of their own.
RADAR_DELAY_SEC: Dict[str, int] = {"alpaca_quant_radar": 15 * 60}


# Sources whose events carry only a day, and the hour (UTC) their collector writes in place of the missing time (public_event_bridge,
# collector-filings/catalysts.py).
DATED_RED_FLAGS: Dict[str, int] = {"sec_red_flags": 0}
DATED_RELEASES: Dict[str, int] = {"openfda": 0, "finra_short_volume": 22}
# Older than this it is history found late. Three days let a Friday filing through that is first read on Sunday.
DATED_MAX_AGE_SEC = 3 * 86400
# Carried by an event whose time is its arrival. What happened earlier that day may have come before or after it.
DATE_ONLY_TAG = "date_only"


def feed_delay(source: Optional[str]) -> int:
    return FEED_DELAY_SEC.get(str(source or "")) or RADAR_DELAY_SEC.get(str(source or ""), 0)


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


def known_at(sources: Mapping[str, int], source: Optional[str], occurred_at: Any, collected_at: Any, max_age_sec: int,
             now: Optional[datetime] = None) -> Optional[datetime]:
    """When a dated event became known, or None for an event with a real time, one found days late, or one that has waited in a backlog."""
    hour = sources.get(str(source or ""))
    if hour is None or not isinstance(occurred_at, datetime) or not isinstance(collected_at, datetime):
        return None
    stamp = (occurred_at if occurred_at.tzinfo else occurred_at.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    if (stamp.hour, stamp.minute, stamp.second, stamp.microsecond) != (hour, 0, 0, 0):
        return None
    now = now or datetime.now(timezone.utc)
    age, waited = _age_sec(occurred_at, now), _age_sec(collected_at, now)
    if age is None or waited is None or age > DATED_MAX_AGE_SEC or waited > max_age_sec:
        return None
    return collected_at if collected_at.tzinfo else collected_at.replace(tzinfo=timezone.utc)


def found_late(sources: Mapping[str, int], source: Optional[str], occurred_at: Any, collected_at: Any, max_age_sec: int,
               now: Optional[datetime] = None) -> bool:
    """Whether an event of these sources with a real time was only read late: it happened within DATED_MAX_AGE_SEC and has not waited
    since it arrived. It keeps its own time, so what came before it is still known."""
    if str(source or "") not in sources:
        return False
    now = now or datetime.now(timezone.utc)
    age, waited = _age_sec(occurred_at, now), _age_sec(collected_at, now)
    return age is not None and waited is not None and age <= DATED_MAX_AGE_SEC and waited <= max_age_sec


def admitted_sql(max_age_sec: int, late_feeds: bool, late_radar: bool = False) -> str:
    """The same limit as a condition on the events table: whether a stored event reached the platform in time to be correlated."""
    limit = str(int(max_age_sec))
    delays = {**(FEED_DELAY_SEC if late_feeds else {}), **(RADAR_DELAY_SEC if late_radar else {})}
    if delays:
        cases = " ".join(f"WHEN '{source}' THEN {int(max_age_sec) + delay}" for source, delay in sorted(delays.items()))
        limit = f"CASE source {cases} ELSE {int(max_age_sec)} END"
    return f"collected_at - occurred_at <= make_interval(secs => {limit})"


__all__ = ["DATED_MAX_AGE_SEC", "DATED_RED_FLAGS", "DATED_RELEASES", "DATE_ONLY_TAG", "FEED_DELAY_SEC", "RADAR_DELAY_SEC", "admitted_sql", "feed_delay", "found_late",
           "known_at", "late_by_design"]
