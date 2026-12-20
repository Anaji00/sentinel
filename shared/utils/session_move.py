"""Which previous close a day move is measured from, and whether a stored move belongs to today's session. Pure.

Fact-check, 18 Dec 2026. The radar loaded the official previous close at the UTC date change (19:00 New York), when the
snapshot's previous bar is still the session before, so the next whole session was measured from the close two sessions
back: 155 of 17 Dec's 211 day-move alerts were really under the 8% bar. Before the open the snapshot's daily bar is still
the last session's, and its move was stamped on pre-market events as today's.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Mapping, Optional, Tuple
from zoneinfo import ZoneInfo

SESSION_DAY_FIELD = "session_day"
_NEW_YORK = ZoneInfo("America/New_York")


def ny_day(ts: Optional[datetime]) -> str:
    """The New York date of a timestamp (a naive one is read as UTC), or "" for none."""
    if ts is None:
        return ""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(_NEW_YORK).date().isoformat()


def bar_day(bar: Optional[Mapping]) -> str:
    """The New York date (YYYY-MM-DD) of a daily bar from its `t` stamp, or "" when it has none."""
    return str((bar or {}).get("t") or "")[:10]


def reference_close(official: Optional[Tuple[str, float]], live_prev_day: str, live_prev_close: float) -> float:
    """The official close when it is for the same session as the live previous bar, else the live previous close.

    A close from another session is the wrong reference whatever its precision; the live feed's own previous close is
    at most a few tenths of a point off, on the right day."""
    if official and live_prev_day and official[0] == live_prev_day and official[1] > 0:
        return float(official[1])
    return float(live_prev_close or 0.0)


def official_is_behind(official_day: str, live_prev_day: str) -> bool:
    """True when the stored official close is for an older session than the live previous bar: time to reload."""
    return bool(official_day and live_prev_day and official_day < live_prev_day)


def todays_move(snapshot: Optional[Mapping], event_day: str) -> dict:
    """The snapshot's day move and gap, only when its daily bar is the event's own New York session.

    A snapshot without a session is unknown, not today's: an empty dict, so the event carries null (not measured)."""
    if not snapshot or not event_day or str(snapshot.get(SESSION_DAY_FIELD) or "") != event_day:
        return {}
    out = {}
    for key in ("day_pct", "gap_pct"):
        value = snapshot.get(key)
        try:
            number = float(value) if value is not None else None
        except (TypeError, ValueError):
            number = None
        if number is not None and number == number:
            out[key] = number
    return out


__all__ = ["SESSION_DAY_FIELD", "ny_day", "bar_day", "reference_close", "official_is_behind", "todays_move"]
