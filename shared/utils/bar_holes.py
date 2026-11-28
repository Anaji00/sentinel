"""Pure detection of sessions with missing minute bars (services/collector-tradfi/bar_hole_repair.py). No I/O."""
from datetime import date, datetime, time, timedelta, timezone
from typing import Dict, List, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo

from shared.utils.market_session import Session, current_session

NY = ZoneInfo("America/New_York")
HOLE_SHARE = 0.6           # a session with under this share of the best recent session's names is holed
MIN_REFERENCE_NAMES = 500  # under this no recent session is trustworthy (a cold database), and nothing is called a hole


def is_trading_day(day: date) -> bool:
    noon = datetime.combine(day, time(12, 0), tzinfo=NY).astimezone(timezone.utc)
    return current_session(noon) == Session.REGULAR


def recent_sessions(now: datetime, count: int) -> List[date]:
    """The last `count` trading days before today in New York, oldest first. Today is left to the live feed and the settle pass."""
    day, out = now.astimezone(NY).date() - timedelta(days=1), []
    while len(out) < count:
        if is_trading_day(day):
            out.append(day)
        day -= timedelta(days=1)
    return out[::-1]


def reference_day(coverage: Mapping[date, int]) -> Optional[date]:
    if not coverage:
        return None
    best = max(coverage, key=lambda d: (coverage[d], d))
    return best if coverage[best] >= MIN_REFERENCE_NAMES else None


def find_holes(coverage: Dict[date, int]) -> List[date]:
    ref = reference_day(coverage)
    if ref is None:
        return []
    return sorted(d for d, n in coverage.items() if n < HOLE_SHARE * coverage[ref])


def session_window(day: date) -> Tuple[datetime, datetime]:
    """The extended session, 04:00 to 20:00 New York time, in UTC."""
    return tuple(datetime.combine(day, t, tzinfo=NY).astimezone(timezone.utc) for t in (time(4, 0), time(20, 0)))  # type: ignore[return-value]


def probe_window(day: date) -> Tuple[datetime, datetime]:
    """One regular-session hour (10:00 to 11:00 ET): names are counted here, so the check scans an hour a day, not the whole table."""
    return tuple(datetime.combine(day, t, tzinfo=NY).astimezone(timezone.utc) for t in (time(10, 0), time(11, 0)))  # type: ignore[return-value]
