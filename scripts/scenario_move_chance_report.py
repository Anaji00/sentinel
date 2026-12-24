"""Read-only: do scenario predictions come true more often than those stocks make such moves anyway? Counts until the registered size is
reached, then the one reading (reports/Scenario move chance and evidence trail pre-registration - 24 Dec.md).
Run: docker exec -i -w /app sentinel-reasoning python - < scripts/scenario_move_chance_report.py"""
import asyncio
import json
import sys

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import move_chance  # noqa: E402
from shared.utils.scenario_claims import VERSION as CLAIMS_VERSION  # noqa: E402

_SQL = """
    SELECT polarity, status, move_chance, base_day FROM scenario_claims
    WHERE version = $1 AND move_chance_version = $2 AND created_at >= '2026-12-24T07:00:00Z' AND status IN ('met', 'not_met')
"""


async def main() -> None:
    db = await get_timescale()
    print(json.dumps(move_chance.reading(await db.query(_SQL, CLAIMS_VERSION, move_chance.VERSION) or []), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
