r"""Does the link checker's lighter read return the same events as the one it replaced, and how much less does it read? Changes nothing.

Both run in one snapshot, so NOW() and the stored events are the same for the two. The old question reads up to a month of events for each name, so
only a few names are asked for. Without names it takes twelve that links start from. In cmd, from the repository:

    docker exec -i -w /app sentinel-agents-fast python - XOM FRO GE < scripts\source_events_check.py"""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

sys.path.insert(0, str(Path.cwd()))

from services.agents import edge_validator as ev  # noqa: E402

OLD_SQL = f"""
    SELECT e.occurred_at FROM generate_series(1, {ev.LOOKBACK_DAYS - 1}) AS slot(n)
    CROSS JOIN LATERAL (
        SELECT occurred_at FROM events
        WHERE occurred_at > NOW() - make_interval(hours => {ev.REACTION_WINDOW_HOURS} * (slot.n + 1))
          AND occurred_at <= NOW() - make_interval(hours => {ev.REACTION_WINDOW_HOURS} * slot.n)
          AND (primary_entity_id = $1 OR headline ~* $2)
        ORDER BY occurred_at DESC LIMIT 1
    ) AS e
"""
_NAMES_SQL = "MATCH (a)-[r]->() WHERE type(r) IN $kinds AND a.id IS NOT NULL RETURN DISTINCT a.id AS id LIMIT 12"


class Measured:
    """Answers as the database client does, and adds up what each question read."""

    def __init__(self, conn: Any) -> None:
        self.conn, self.megabytes, self.seconds = conn, 0.0, 0.0

    async def query(self, sql: str, *params: Any) -> List[Dict[str, Any]]:
        plan = json.loads(await self.conn.fetchval("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) " + sql, *params, timeout=300))[0]
        self.megabytes += (plan["Plan"]["Shared Hit Blocks"] + plan["Plan"]["Shared Read Blocks"]) * 8 / 1024
        started = time.monotonic()
        rows = await self.conn.fetch(sql, *params, timeout=300)
        self.seconds += time.monotonic() - started
        return [{k: v.isoformat() if hasattr(v, "isoformat") else v for k, v in dict(r).items()} for r in rows]


async def main(names: List[str]) -> int:
    from shared.db import get_neo4j, get_timescale

    db = await get_timescale()
    if not names:
        rows = await (await get_neo4j()).query(_NAMES_SQL, {"kinds": ev.EXPOSURE_PREDICATES})
        names = [str(r["id"]).strip().upper() for r in rows]
    different = 0
    for name in names:
        async with db._pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
            before, after = Measured(conn), Measured(conn)
            old = [r["occurred_at"] for r in await before.query(OLD_SQL, name, ev._word_pattern(name))]
            new = [r["occurred_at"] for r in await ev.latest_source_events(after, name)]
        different += old != new
        print(f"{name}: {len(old)} events, {'same' if old == new else 'DIFFERENT'}, {before.megabytes:.0f} MB -> {after.megabytes:.0f} MB, "
              f"{before.seconds:.1f} s -> {after.seconds:.1f} s", flush=True)
    print(f"{len(names)} names, {different} different")
    return 1 if different else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main([a.upper() for a in sys.argv[1:]])))
