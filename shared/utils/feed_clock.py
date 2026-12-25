"""
shared/utils/feed_clock.py

When a live feed last delivered, and since when it has been delivering without a break.

A heartbeat proves a process is running, not that anything reaches it. AISStream stopped delivering on 23 December 2026 while
collector-ais stayed connected and healthy, and the gap detector read the silence as 152 ships going dark. A detector that
reads silence has to know when the feed itself was silent. Pure; the Redis side is in shared/utils/heartbeat.py.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Optional

# Longer than any quiet spell of a feed that delivers thousands of messages a day, shorter than the shortest dark threshold (1 h).
FEED_SILENT_AFTER_SEC = 1800.0
# How often a steady feed's clock is stored. The end of a silence is stored at once.
SAVE_EVERY_SEC = 15.0


@dataclass(frozen=True)
class FeedWindow:
    """The unbroken stretch of delivery ending at the last message, in seconds since 1970."""

    delivering_since: float
    last_message_at: float

    def silent_for(self, now: float) -> float:
        return max(0.0, now - self.last_message_at)

    def is_silent(self, now: float) -> bool:
        return self.silent_for(now) >= FEED_SILENT_AFTER_SEC

    def as_dict(self) -> dict[str, float]:
        return {"delivering_since": self.delivering_since, "last_message_at": self.last_message_at}


def parse_window(row: Mapping[str, object]) -> FeedWindow:
    """The window stored by `as_dict`. Raises KeyError, TypeError or ValueError on anything else."""
    since, last = float(str(row["delivering_since"])), float(str(row["last_message_at"]))
    if not 0.0 < since <= last < float("inf"):
        raise ValueError(f"not a feed window: {since} to {last}")
    return FeedWindow(since, last)


class FeedClock:
    """The collector's side: told of every message, it keeps the window and says when to store it."""

    def __init__(self, started_at: float, window: Optional[FeedWindow] = None) -> None:
        self.window = window
        self._started_at = started_at
        self._saved_at: Optional[float] = None

    def message(self, now: float) -> bool:
        """Records a message. True when the window should be stored now."""
        if self.window is None or self.window.is_silent(now):
            self.window = FeedWindow(now, now)
            self._saved_at = None
        else:
            self.window = FeedWindow(self.window.delivering_since, max(now, self.window.last_message_at))
        return self._saved_at is None or now - self._saved_at >= SAVE_EVERY_SEC

    def since(self, now: float) -> float:
        """Since when the feed has delivered without a break, for a message arriving now."""
        return now if self.window is None or self.window.is_silent(now) else self.window.delivering_since

    def saved(self, now: float) -> None:
        self._saved_at = now

    def silent_for(self, now: float) -> float:
        """Seconds since the last message, or since the start when none is on record."""
        return self.window.silent_for(now) if self.window else max(0.0, now - self._started_at)


__all__ = ["FEED_SILENT_AFTER_SEC", "SAVE_EVERY_SEC", "FeedClock", "FeedWindow", "parse_window"]
