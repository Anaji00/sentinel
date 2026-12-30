"""
services/agents/source_report_job.py

Once a day, for each finished UTC day: what every source delivered (source_report_daily) and every outside service called (api_calls_daily). The pure
part and the meaning of each figure are in shared/utils/source_report.py. Reads counters and small indexed ranges, calls no source and no model.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timezone
from typing import Any, Dict, List

from shared.utils import source_report as sr
from shared.utils.api_meter import DAY_KEY
from shared.utils.development_calls import as_time
from shared.utils.quiet_failures import swallowed
from shared.utils.source_coverage import source_coverage

logger = logging.getLogger("agent.source_report")

FIRST_DELAY_SEC = 10 * 60
POLL_SEC = 3600
_DONE_SQL = "SELECT DISTINCT day FROM source_report_daily WHERE day >= $1::date - 7"
_SOURCE_SQL = """
    INSERT INTO source_report_daily (day, source, kind, items, median_delay_sec, within_15m_share, own_time_share, newest_at, rows_read, rows_total,
                                     partly_read)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
    ON CONFLICT (day, source) DO UPDATE SET kind = EXCLUDED.kind, items = EXCLUDED.items, median_delay_sec = EXCLUDED.median_delay_sec,
        within_15m_share = EXCLUDED.within_15m_share, own_time_share = EXCLUDED.own_time_share, newest_at = EXCLUDED.newest_at,
        rows_read = EXCLUDED.rows_read, rows_total = EXCLUDED.rows_total, partly_read = EXCLUDED.partly_read"""
_API_SQL = """
    INSERT INTO api_calls_daily (day, service, host, calls, refused, failed) VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (day, service, host) DO UPDATE SET calls = EXCLUDED.calls, refused = EXCLUDED.refused, failed = EXCLUDED.failed"""
_COLUMNS = ("source", "kind", "items", "median_delay_sec", "within_15m_share", "own_time_share", "newest_at", "rows_read", "rows_total", "partly_read")


class SourceReportJob:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(FIRST_DELAY_SEC)
        while True:
            try:
                today = datetime.now(timezone.utc).date()
                done = [r["day"] for r in await self.db.query(_DONE_SQL, today) or []]
                for day in sr.days_due(done, today):
                    logger.info("Source report %s: %s sources", day, await self.report(day, newest=day == max(sr.days_due([], today))))
            except Exception as e:
                swallowed("agents.source_report.pass", e, logger)
            await asyncio.sleep(POLL_SEC)

    async def _tables(self, day: date) -> List[Dict[str, Any]]:
        out = []
        for feed in sr.TABLE_FEEDS:
            try:
                rows = await self.db.query(sr.table_sql(feed), day)
            except Exception as e:                      # one missing table leaves its own row out, not the report
                swallowed("agents.source_report.table", e, logger, detail=feed.table)
                continue
            newest = rows[0]["newest_at"]               # text from the database layer, which its own insert refuses
            out.append({"source": feed.table, "kind": "table", "items": int(rows[0]["items"] or 0), "newest_at": as_time(newest) if newest else None})
        return out

    async def report(self, day: date, newest: bool = True) -> int:
        """Writes one day; the number of sources in it. How much of a source was read is known only as it stands now, so only the newest day gets it."""
        by = {r["source"]: r for r in sr.event_rows(await self.raw.hgetall(sr.ITEMS_KEY.format(day=day.isoformat())) or {})}
        by.update({r["source"]: r for r in await self._tables(day)})
        for c in await source_coverage(self.raw) if newest else []:
            source, at = str(c["source"]).lower(), c["newest_item_epoch"]
            row = by.setdefault(source, {"source": source, "kind": "coverage", "items": int(c["rows_read"] or 0)})
            row.update(newest_at=datetime.fromtimestamp(at, tz=timezone.utc) if at else row.get("newest_at"), rows_read=c["rows_read"],
                       rows_total=c["rows_total"], partly_read=c["partly_read"] if c["rows_read"] is not None else None)
        calls = sr.api_rows(await self.raw.hgetall(DAY_KEY.format(day=day.isoformat())) or {})
        if calls:
            await self.db.execute_many(_API_SQL, [(day, r["service"], r["host"], r["calls"], r["refused"], r["failed"]) for r in calls])
        # Last: a source row marks the day as reported.
        await self.db.execute_many(_SOURCE_SQL, [(day, *(row.get(c) for c in _COLUMNS)) for row in by.values()])
        return len(by)


__all__ = ["SourceReportJob"]
