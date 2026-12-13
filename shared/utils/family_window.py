"""The strongest alert of a rule family, not the first (13 Dec 2026). Pure: the caller passes the clock.

A family has a few scenarios a day, and they went to whichever alerts arrived first. Alerts are held for one window and
the strongest of each family is released; the others wait for the next window, so a quiet family loses nothing but time.
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

MAX_PER_FAMILY = 16


class FamilyWindow:
    def __init__(self, hold_sec: float) -> None:
        self.hold_sec = hold_sec
        # family -> {key: (rank, item)}, and when its current window opened.
        self._held: Dict[str, Dict[str, Tuple[Any, Any]]] = {}
        self._opened: Dict[str, float] = {}

    def __len__(self) -> int:
        return sum(len(v) for v in self._held.values())

    def offer(self, family: str, key: str, item: Any, rank: Any, now: float) -> bool:
        """Holds the item. False when the family's list was full and its weakest (possibly this one) was dropped."""
        held = self._held.setdefault(family, {})
        if not held:
            self._opened[family] = now
        held[key] = (rank, item)
        if len(held) <= MAX_PER_FAMILY:
            return True
        del held[min(held, key=lambda k: held[k][0])]
        return False

    def release(self, now: float) -> List[Any]:
        """The strongest item of each family whose window has run; that family's next window starts now."""
        out: List[Any] = []
        for family, held in list(self._held.items()):
            if not held or now - self._opened[family] < self.hold_sec:
                continue
            best = max(held, key=lambda k: held[k][0])
            out.append(held.pop(best)[1])
            self._opened[family] = now
            if not held:
                del self._held[family]
        return out


__all__ = ["FamilyWindow", "MAX_PER_FAMILY"]
