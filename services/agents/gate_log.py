"""Writes the model gate's decisions (shared/utils/gate_log.py) in batches, off the calling path. A failed or overfull batch is counted and discarded: the log
must never delay or fail an agent's model call."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, List

from shared.utils import gate_log as gl
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.tasks import safe_create_task

logger = logging.getLogger("agent.gate_log")

FLUSH_ROWS = 50
FLUSH_AFTER_SEC = 60.0
MAX_BUFFERED = 2000
INSERT_SQL = (f"INSERT INTO inference_gate_log ({', '.join(gl.COLUMNS)}) "
              f"VALUES ({', '.join(f'${i}' for i in range(1, len(gl.COLUMNS) + 1))})")


class GateLog:
    def __init__(self, db: Any):
        self.db = db
        self._rows: List[tuple] = []
        self._since = time.monotonic()
        self._timer: Any = None

    def add(self, row: tuple) -> None:
        if self.db is None:
            return
        if len(self._rows) >= MAX_BUFFERED:
            dropped("agents.gate_log.buffer_full", "gate decisions are not being written fast enough; this one is not logged", logger)
            return
        if not self._rows:
            self._since = time.monotonic()
        self._rows.append(row)
        if len(self._rows) >= FLUSH_ROWS or time.monotonic() - self._since >= FLUSH_AFTER_SEC:
            batch, self._rows = self._rows, []
            safe_create_task(self._write(batch), name="gate-log-write")
        elif self._timer is None or self._timer.done():
            # A quiet agent's next candidate may be hours away, and its rows waited in memory for it (found 27 Nov 2026).
            self._timer = safe_create_task(self._flush_later(), name="gate-log-timer")

    async def _flush_later(self) -> None:
        await asyncio.sleep(FLUSH_AFTER_SEC)
        await self.flush()

    async def flush(self) -> None:
        batch, self._rows = self._rows, []
        if batch:
            await self._write(batch)

    async def _write(self, batch: List[tuple]) -> None:
        try:
            await self.db.execute_many(INSERT_SQL, batch)
        except Exception as e:
            swallowed("agents.gate_log.write", e, logger, detail=f"{len(batch)} decision(s) not stored")


__all__ = ["FLUSH_AFTER_SEC", "FLUSH_ROWS", "GateLog", "INSERT_SQL", "MAX_BUFFERED"]
