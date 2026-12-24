"""Reads the two tables behind an alert's record (shared/utils/alert_record.py) and keeps them for ten minutes: both change once a day. A read
that fails is said in the text, never a reason to hold an alert."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import date
from typing import Any, Awaitable, Callable, Dict, Mapping, Optional, Tuple

from shared.utils import alert_record as ar
from shared.utils.quiet_failures import swallowed
from shared.utils.signal_store import PRODUCER_GRADES_V2_KEY

logger = logging.getLogger("sentinel.alert_record")

KEEP_SEC = 600.0
RETRY_SEC = 60.0                             # after a failed read
TIMEOUT_SEC = 3.0
_COUNTS_SQL = """
    SELECT day, rule_id, rule_name, triggers, matched, matched_placebo, matched_both, unread, settings FROM rule_placebo_daily
    WHERE day > $1::date AND day > CURRENT_DATE - 90
"""


class AlertRecords:
    def __init__(self) -> None:
        self._kept: Dict[str, Tuple[float, Any, bool]] = {}

    async def _read(self, name: str, make: Callable[[], Awaitable[Any]]) -> Tuple[Any, bool]:
        now = time.monotonic()
        held = self._kept.get(name)
        if held and now < held[0]:
            return held[1], held[2]
        try:
            value, ok = await asyncio.wait_for(make(), TIMEOUT_SEC), True
        except Exception as exc:
            swallowed(f"alert_record.{name}", exc, logger)
            value, ok = None, False
        self._kept[name] = (now + (KEEP_SEC if ok else RETRY_SEC), value, ok)
        return value, ok

    async def tables(self, db: Any, redis: Any) -> Tuple[Optional[Mapping[str, Any]], bool, Optional[Mapping[str, Any]]]:
        """The grader's table, whether it could be read, and the chance counts by rule (None when they could not be read)."""
        async def grades() -> Any:
            blob = await getattr(redis, "raw", redis).get(PRODUCER_GRADES_V2_KEY)
            return json.loads(blob) if blob else None

        async def counts() -> Any:
            return ar.chance_table(await db.query(_COUNTS_SQL, date.fromisoformat(ar.COUNTS_SINCE)) or [])

        (table, readable), (chance, _) = await asyncio.gather(self._read("grades", grades), self._read("chance", counts))
        return table, readable, chance

    async def of(self, db: Any, redis: Any, rule_name: Any, rule_id: Any, entity_id: Any) -> Dict[str, ar.Line]:
        table, readable, chance = await self.tables(db, redis)
        return ar.record(table, chance, rule_name, rule_id, entity_id, readable)


__all__ = ["AlertRecords", "KEEP_SEC"]
