"""Read-only. The late-December agent read with its second measure (reports/Agent read second check pre-registration - 24 Dec.md). Prints the registered
read unchanged, the second measure, and the verdict that counts. Counts only before 28 December 2026, below 20 graded entry sessions, or
while another first-look agent is short (reports/Agent read timing pre-registration - 25 Dec.md).
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/agent_read_checked.py"""
import asyncio
import json
import sys
from collections import defaultdict
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils.agent_clusters import entry_day  # noqa: E402
from shared.utils.agent_read_check import ReadCall, checked_read, one_look  # noqa: E402
from shared.utils.preregistered_reads import AGENT_CALLS_SINCE, AGENT_HORIZON_H  # noqa: E402

NY = ZoneInfo("America/New_York")
# The registered read's own selection (scripts/agent_read_december.py), with the ticker and the stored beta.
_CALLS = """
    SELECT agent_name, upper(ticker) AS ticker, occurred_at, direction, excess_beta, beta_126d FROM agent_predictions
    WHERE occurred_at >= $1 AND horizon_hours = $2 AND agent_name IS NOT NULL AND direction IN ('up', 'down') AND excess_beta IS NOT NULL
"""
_SESSIONS = "SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= DATE '2026-11-01' ORDER BY day"
_CLOSES = "SELECT upper(ticker) AS ticker, day, close FROM daily_bars WHERE upper(ticker) = ANY($1::text[]) AND day >= DATE '2026-11-25' AND close > 0"


def _day(value: object) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


async def main() -> None:
    db = await get_timescale()
    sessions = [_day(r["day"]) for r in await db.query(_SESSIONS) or []]
    calls = []
    for r in await db.query(_CALLS, AGENT_CALLS_SINCE, AGENT_HORIZON_H) or []:
        at = r["occurred_at"]
        at = at if isinstance(at, datetime) else datetime.fromisoformat(str(at).replace("Z", "+00:00"))
        ny = at.astimezone(NY)
        ref = ny.date() if ny.hour >= 16 else date.fromordinal(ny.date().toordinal() - 1)
        calls.append(ReadCall(r["agent_name"], r["ticker"], at, r["direction"], entry_day(sessions, ref), r["excess_beta"], r["beta_126d"]))
    closes = defaultdict(dict)
    for r in await db.query(_CLOSES, sorted({c.ticker for c in calls} | {"SPY"})) or []:
        closes[r["ticker"]][_day(r["day"])] = float(r["close"])
    today = datetime.now(timezone.utc).date()
    print(json.dumps(one_look(checked_read(calls, sessions, closes, today), today), indent=2))


asyncio.run(main())
