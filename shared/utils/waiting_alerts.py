"""
shared/utils/waiting_alerts.py

Alerts good enough for a scenario that found the model busy or the hosted quota full (24 Dec 2026). Pure: the caller supplies the ranks.

First come, first kept is how it has always worked. Ranked (SCENARIO_QUOTA_RANK), a full list gives up its weakest alert instead of the
newcomer, and an alert whose scenario was lost to the quota gets one second try.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Tuple

LIMIT = 32
REMEMBERED = 200


class WaitingAlerts:
    def __init__(self, rank: Callable[[Any], float], limit: int = LIMIT) -> None:
        self.rank, self.limit = rank, limit
        self._items: Dict[str, Any] = {}
        self._second_tries: Dict[str, None] = {}         # newest last

    def __len__(self) -> int:
        return len(self._items)

    def add(self, key: str, item: Any, ranked: bool = False) -> Optional[Any]:
        """Holds the item; returns the one that had to go, which is `item` itself when it was not taken."""
        if len(self._items) < self.limit or key in self._items:
            self._items[key] = item
            return None
        if not ranked:
            return item
        weakest = min(self._items, key=lambda k: self.rank(self._items[k]))
        if self.rank(self._items[weakest]) >= self.rank(item):
            return item
        gone = self._items.pop(weakest)
        self._items[key] = item
        return gone

    def take_all(self) -> List[Tuple[str, Any]]:
        out, self._items = list(self._items.items()), {}
        return out

    def grant_second_try(self, key: str) -> bool:
        """True once per alert."""
        if key in self._second_tries:
            return False
        while len(self._second_tries) >= REMEMBERED:
            self._second_tries.pop(next(iter(self._second_tries)))
        self._second_tries[key] = None
        return True

    def on_second_try(self, key: str) -> bool:
        return key in self._second_tries


__all__ = ["LIMIT", "REMEMBERED", "WaitingAlerts"]
