"""Does the 5-minute continuous aggregate cover a window as completely as the raw bars would? (swe-review R2, 22 Nov 2026.) Pure; no I/O.

The aggregate refreshes only the last day (migrate.py, `start_offset => 1 day`), so bars backfilled for an older date never reach it and the aggregate can hold some rows for
an instrument while missing whole sessions. The signal study reads the aggregate only when this says it is complete, and otherwise reads the raw bars (counted by the caller).
A session day (a day the instrument has a daily bar) must have aggregate rows, and not much fewer than a typical day's; the newest `skip_recent` days are not required, since
the aggregate lags the raw bars by its refresh window. With no known session days the aggregate cannot be checked, so it is not trusted."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timezone
from typing import Iterable, List, Optional, Sequence, Tuple

MIN_DAY_SHARE = 0.3          # a covered day needs at least this share of the median covered day's buckets
SKIP_RECENT_DAYS = 2


def _as_day(value: object) -> Optional[date]:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def bucket_days(epochs: Iterable[float]) -> Counter:
    """Aggregate buckets per UTC day, from the bucket epochs."""
    out: Counter = Counter()
    for t in epochs:
        out[datetime.fromtimestamp(float(t), timezone.utc).date()] += 1
    return out


def suspect_days(per_day: Counter, session_days: Sequence[object], skip_recent: int = SKIP_RECENT_DAYS, first_raw_day: Optional[object] = None) -> Tuple[bool, List[date], str]:
    """(checkable, days the aggregate looks thin or empty on, why not checkable). `session_days` are the instrument's daily-bar days in the window; `first_raw_day` is the day
    its raw intraday bars begin (daily bars go back further, and days before the raw bars began cannot be in the aggregate either). A suspect day is not yet a gap: a thinly
    traded name has quiet days, so the caller compares those days against the raw bars of that one day."""
    start = _as_day(first_raw_day) if first_raw_day is not None else None
    days = sorted({d for d in (_as_day(x) for x in session_days) if d is not None and (start is None or d >= start)})
    if not days:
        return False, [], "no session days to check against"
    required = days[:-skip_recent] if skip_recent and len(days) > skip_recent else []
    counts = sorted(per_day[d] for d in per_day if per_day[d] > 0)
    median = counts[len(counts) // 2] if counts else 0
    return True, [d for d in required if per_day.get(d, 0) == 0 or per_day[d] < MIN_DAY_SHARE * median], ""


def covers(per_day: Counter, session_days: Sequence[object], skip_recent: int = SKIP_RECENT_DAYS, first_raw_day: Optional[object] = None) -> Tuple[bool, str]:
    """(complete, why not) with no raw comparison: every suspect day counts as a gap."""
    ok, suspects, why = suspect_days(per_day, session_days, skip_recent, first_raw_day)
    if not ok:
        return False, why
    return (not suspects), (f"thin or empty on {suspects[0]}" if suspects else "")


__all__ = ["MIN_DAY_SHARE", "SKIP_RECENT_DAYS", "bucket_days", "covers", "suspect_days"]
