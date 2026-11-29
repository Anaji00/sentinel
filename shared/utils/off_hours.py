"""A pre-market or after-hours move judged against the same session's past moves. Pure; no I/O."""
from __future__ import annotations

from datetime import date, datetime, time, timezone
from typing import Mapping, Sequence, Tuple
from zoneinfo import ZoneInfo

import numpy as np

from shared.utils.market_session import Session

_NY = ZoneInfo("America/New_York")
WINDOWS = {Session.PRE_MARKET: (time(4, 0), time(9, 30)), Session.REGULAR: (time(9, 30), time(16, 0)),
           Session.AFTER_HOURS: (time(16, 0), time(20, 0))}


def window(day: date, session: Session) -> Tuple[datetime, datetime]:
    """The session's start and end on `day`, in UTC."""
    start, end = WINDOWS[session]
    return tuple(datetime.combine(day, t, tzinfo=_NY).astimezone(timezone.utc) for t in (start, end))   # type: ignore[return-value]


def moves(tickers: Sequence[str], last: Mapping[str, float], base: np.ndarray) -> np.ndarray:
    """One past day's row: each ticker's last print over its base close, less one; NaN where either is missing."""
    out = np.full(len(tickers), np.nan)
    for i, t in enumerate(tickers):
        if t in last and np.isfinite(base[i]) and base[i] > 0:
            out[i] = last[t] / base[i] - 1.0
    return out


__all__ = ["WINDOWS", "moves", "window"]
