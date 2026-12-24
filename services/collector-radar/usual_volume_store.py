"""Keeps each stock's usual minute volume for each half hour of the session (shared/utils/usual_volume.py). Recorded only.

One Redis hash a half hour, ticker -> "mean|sessions", read when the half hour starts and written when it is over, so a sweep of 11,000 stocks costs no
request. The half hour before is held too, because the free feed runs up to fifteen minutes late. A restart loses the half hour it falls in.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, Optional, Tuple

from shared.utils import usual_volume as uv
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.radar.usual_volume")

KEY = "sentinel:radar:usual_volume:{slot}"
TTL_SEC = 30 * 86400
Slot = Tuple[str, int]


class UsualVolume:
    def __init__(self, raw: Any):
        self._raw = raw
        self._base: Dict[Slot, Dict[str, uv.Usual]] = {}
        self._sums: Dict[Slot, Dict[str, Tuple[float, int]]] = {}

    async def begin_sweep(self, now: datetime) -> None:
        """Stores the half hours that are over and loads the ones a bar may belong to. A slot that cannot be loaded is tried again next sweep, and no
        bar is counted for it meanwhile: storing it without its history would start the average over."""
        open_slots = {s for s in (uv.slot_of(now), uv.slot_of(now - timedelta(minutes=uv.SLOT_MIN))) if s}
        try:
            for slot in [s for s in self._base if s not in open_slots]:
                rows = uv.folded(self._base[slot], self._sums.get(slot, {}))
                if rows:
                    key = KEY.format(slot=slot[1])
                    await self._raw.hset(key, mapping=rows)
                    await self._raw.expire(key, TTL_SEC)
                del self._base[slot]
                self._sums.pop(slot, None)
            for slot in open_slots - self._base.keys():
                stored = await self._raw.hgetall(KEY.format(slot=slot[1])) or {}
                found = {(k.decode() if isinstance(k, bytes) else str(k)): uv.parse(v) for k, v in stored.items()}
                self._base[slot] = {k: u for k, u in found.items() if u}
        except Exception as exc:
            swallowed("collector_radar.usual_volume", exc, logger)

    def note(self, ticker: str, volume: float, bar_at: Optional[datetime]) -> Optional[uv.Usual]:
        """Counts one minute bar and returns what was usual before today, if anything is known."""
        slot = uv.slot_of(bar_at) if bar_at is not None else None
        if slot is None or slot not in self._base or volume <= 0:
            return None
        sums = self._sums.setdefault(slot, {})
        total, n = sums.get(ticker, (0.0, 0))
        sums[ticker] = (total + volume, n + 1)
        return self._base[slot].get(ticker)


__all__ = ["KEY", "UsualVolume"]
