"""Flags producers whose stored anomaly scores can no longer rank (shared/utils/score_health.py). Read-only.
Exit code 1 when a problem is not on the known list.

    docker cp scripts/check_score_health.py sentinel-factor-model:/tmp/csh.py
    docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python /tmp/csh.py [hours]
"""
import asyncio
import sys

from shared.db import get_timescale
from shared.utils.score_health import check_all


async def main() -> int:
    hours = int(sys.argv[1]) if len(sys.argv) > 1 else 24
    db = await get_timescale()
    rows = await db.query(
        "SELECT type, source, round(anomaly_score::numeric, 3)::float AS s, count(*) AS k FROM events "
        "WHERE created_at > NOW() - ($1 || ' hours')::interval AND anomaly_score IS NOT NULL GROUP BY 1, 2, 3", str(hours)) or []
    found = check_all([(r["type"], r["source"], r["s"], r["k"]) for r in rows])
    new = [f for f in found if not f["known"]]
    print(f"score health, last {hours} h: {len(new)} new problem producer(s), {len(found) - len(new)} known")
    for f in found:
        tag = f"known: {f['known']}" if f["known"] else "NEW"
        print(f"  {f['type']} / {f['source']} ({f['events']} events): {'; '.join(f['problems'])}  [{tag}]")
    return 1 if new else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
