"""Read-only. Counts for the registered late-December agent read (reports/Agent read pre-registration - late December.md), never its results: those come from
scripts/agent_read_checked.py, which prints them unchanged beside the second measure and only when the first-look agents can be judged together.
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/agent_read_december.py"""
import asyncio
import json
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils.agent_clusters import entry_day  # noqa: E402
from shared.utils.preregistered_reads import AGENT_CALLS_SINCE, AGENT_HORIZON_H, agent_read  # noqa: E402

NY = ZoneInfo("America/New_York")
_CALLS = """
    SELECT agent_name, occurred_at, direction, excess_beta FROM agent_predictions
    WHERE occurred_at >= $1 AND horizon_hours = $2 AND agent_name IS NOT NULL AND direction IN ('up', 'down') AND excess_beta IS NOT NULL
"""
_SESSIONS = "SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= DATE '2026-11-01' ORDER BY day"


async def main() -> None:
    db = await get_timescale()
    sessions = [r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10]) for r in await db.query(_SESSIONS) or []]
    calls = []
    for r in await db.query(_CALLS, AGENT_CALLS_SINCE, AGENT_HORIZON_H) or []:
        at = r["occurred_at"]
        at = at if isinstance(at, datetime) else datetime.fromisoformat(str(at).replace("Z", "+00:00"))
        ny = at.astimezone(NY)
        # The grader's entry: the New York date at or after 16:00, else the day before (shared/utils/excess_return.aligned_window).
        ref = ny.date() if ny.hour >= 16 else date.fromordinal(ny.date().toordinal() - 1)
        calls.append((r["agent_name"], entry_day(sessions, ref), r["direction"], r["excess_beta"]))
    print(json.dumps(agent_read(calls, date.min), indent=2))


asyncio.run(main())
