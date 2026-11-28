"""Give a parked excess grade another go when its bars have since arrived (review F13 follow-up, 26 Nov 2026).

Rows were parked after three passes without bars before F13, when a late bar top-up was counted like a missing one. A parked row is released only if the stock has a
daily close on or after its exit date AND one in the five days up to its call date, so the grader can price the window from real closes; the grader then grades it or parks
it again after three passes. Dry run unless --apply; a second run releases nothing that is already released. Writes only `excess_attempts`.
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - [--apply] < scripts/unpark_excess_grades.py
"""
import asyncio
import sys

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402

_PRICEABLE = """
    FROM agent_predictions p
    WHERE p.excess_graded_at IS NULL AND p.excess_attempts >= 3 AND p.ticker IS NOT NULL AND coalesce(p.horizon_hours, 0) > 0
      AND EXISTS (SELECT 1 FROM daily_bars b WHERE b.ticker = upper(p.ticker) AND b.close > 0
                  AND b.day >= (p.occurred_at + make_interval(hours => p.horizon_hours))::date)
      AND EXISTS (SELECT 1 FROM daily_bars b WHERE b.ticker = upper(p.ticker) AND b.close > 0
                  AND b.day <= p.occurred_at::date AND b.day >= p.occurred_at::date - 5)
"""
_RELEASE = "UPDATE agent_predictions SET excess_attempts = 0 WHERE id IN (SELECT p.id " + _PRICEABLE + ")"


async def main(apply: bool) -> None:
    db = await get_timescale()
    parked = (await db.query_one("SELECT count(*) AS n FROM agent_predictions WHERE excess_graded_at IS NULL AND excess_attempts >= 3"))["n"]
    priceable = (await db.query_one("SELECT count(*) AS n " + _PRICEABLE))["n"]
    print(f"parked {parked}, of which priceable now {priceable}; apply={apply}")
    if apply and priceable:
        await db.execute(_RELEASE)
        print("parked after release:", (await db.query_one("SELECT count(*) AS n FROM agent_predictions WHERE excess_graded_at IS NULL AND excess_attempts >= 3"))["n"])


asyncio.run(main("--apply" in sys.argv))
