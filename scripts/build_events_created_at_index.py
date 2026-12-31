r"""Give the chunks that `events` already has the index on created_at, without stopping writes. Safe to run again: it skips what is there.

Migration 0170 puts the index on the table alone, so only chunks made after it carry one: building on every chunk inside a migration would hold
up inserts into the current week for as long as it reads that week. Here each chunk is built on its own with CREATE INDEX CONCURRENTLY, which lets
inserts, updates and reads go on. TimescaleDB has no such option for the whole table. It prints each chunk, its time and its size.

The container does not hold scripts/, so it is piped in. From the repository, in cmd:

    docker exec -i -w /app sentinel-factor-model python - < scripts\build_events_created_at_index.py
    docker exec -i -w /app sentinel-factor-model python - --drop < scripts\build_events_created_at_index.py

--drop is the way back: it removes the index from every chunk, also without stopping writes, then from the table."""
from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

sys.path.insert(0, str(Path.cwd()))

INDEX = "events_created_at_idx"
BUILD_TIMEOUT_SEC = 3600
# The newest chunk first: it is the one most reads want.
_CHUNKS_SQL = """
    SELECT format('%I.%I', c.chunk_schema, c.chunk_name) AS chunk, c.chunk_name AS name, c.chunk_schema AS schema, i.index_name, i.valid
    FROM timescaledb_information.chunks c
    LEFT JOIN LATERAL (
        SELECT format('%I.%I', n.nspname, k.relname) AS index_name, x.indisvalid AS valid
        FROM pg_index x JOIN pg_class k ON k.oid = x.indexrelid JOIN pg_namespace n ON n.oid = k.relnamespace
        WHERE x.indrelid = format('%I.%I', c.chunk_schema, c.chunk_name)::regclass AND pg_get_indexdef(x.indexrelid) LIKE '%USING btree (created_at)'
        ORDER BY x.indisvalid DESC LIMIT 1
    ) i ON true
    WHERE c.hypertable_schema = 'public' AND c.hypertable_name = 'events' ORDER BY c.range_end DESC
"""
_ON_TABLE_SQL = "SELECT 1 AS there FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1"


async def _each_chunk(db: Any, drop: bool) -> int:
    chunks: List[Dict[str, Any]] = [dict(r) for r in await db.query(_CHUNKS_SQL) or []]
    changed = 0
    for c in chunks:
        started = time.monotonic()
        if c["index_name"] and (drop or not c["valid"]):                  # an unfinished build leaves an index nobody can read
            await db.execute_without_transaction(f"DROP INDEX CONCURRENTLY IF EXISTS {c['index_name']}", timeout=BUILD_TIMEOUT_SEC)
            changed += 1
        if drop or c["valid"]:
            continue
        name = f"{c['name']}_{INDEX}"
        await db.execute_without_transaction(f'CREATE INDEX CONCURRENTLY "{name}" ON {c["chunk"]} (created_at)', timeout=BUILD_TIMEOUT_SEC)
        size = (await db.query("SELECT pg_size_pretty(pg_relation_size(format('%I.%I', $1::text, $2::text)::regclass)) AS size", c["schema"], name))[0]["size"]
        print(f"{c['chunk']}: built in {time.monotonic() - started:.0f} s, {size}", flush=True)
        changed += 1
    return changed


async def main(drop: bool = False) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    if not drop and not await db.query(_ON_TABLE_SQL, INDEX):
        print("The table does not have the index yet: apply migration 0170 first.")
        return 1
    print(f"{await _each_chunk(db, drop)} chunks {'cleared' if drop else 'built'}.")
    if drop:
        await db.execute_without_transaction(f"DROP INDEX IF EXISTS {INDEX}", timeout=BUILD_TIMEOUT_SEC)
        print("Removed from the table. To put it back, delete 0170_events_created_at_index from schema_migrations and apply migrations again.")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main("--drop" in sys.argv[1:])))
