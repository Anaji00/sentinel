"""Read-only. Grades the registered peer-alert tier test (reports/Peer alert tier pre-registration - 4 Dec.md). Prints counts only until 20 sessions exist.
Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/peer_tier_test.py
Reads correlations from 4 December 2026 on and daily bars of those tickers only, 200 tickers at a time."""
import asyncio
import json
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils.paper_ledger import entry_session  # noqa: E402
from shared.utils.preregistered_reads import PEER_FIRST_SESSION, PEER_RULE_PREFIX, peer_group, peer_verdict  # noqa: E402
from shared.utils.producer_grades import move_ratio  # noqa: E402

_ALERTS = """
    SELECT upper(primary_entity_id) AS t, detected_at AS at, metrics_summary AS m FROM correlations
    WHERE detected_at >= $1::date - 3 AND detected_at < $1::date + 60 AND rule_name LIKE $2 AND primary_entity_id ~ '^[A-Z]{1,5}$'
    ORDER BY detected_at
"""
_BARS = "SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND open > 0 AND close > 0 ORDER BY ticker, day"


def _day(x: object) -> date:
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


async def main() -> None:
    db = await get_timescale()
    alerts = await db.query(_ALERTS, PEER_FIRST_SESSION, PEER_RULE_PREFIX + "%") or []
    tickers = sorted({r["t"] for r in alerts} | {"SPY"})
    since = PEER_FIRST_SESSION - timedelta(days=130)
    bars: dict = {}
    for i in range(0, len(tickers), 200):
        for r in await db.query(_BARS, tickers[i:i + 200], since) or []:
            d, o, c = bars.setdefault(r["ticker"], ([], [], []))
            d.append(_day(r["day"]))
            o.append(float(r["open"]))
            c.append(float(r["close"]))
    if "SPY" not in bars:
        print("no SPY bars: nothing graded")
        return
    spy = {d: (o, c) for d, o, c in zip(*bars["SPY"])}
    units: dict = {}
    dropped = {"no_group": 0, "no_bars": 0}
    for r in alerts:
        m = json.loads(r["m"]) if isinstance(r["m"], str) else r["m"]
        group = peer_group(m)
        if group is None:
            dropped["no_group"] += 1
            continue
        b = bars.get(r["t"])
        at = r["at"] if isinstance(r["at"], datetime) else datetime.fromisoformat(str(r["at"]).replace("Z", "+00:00"))
        i = entry_session(b[0], at) if b else None
        got = move_ratio(b[0], b[1], b[2], spy, at, 1) if b else None
        if i is None or got is None:
            dropped["no_bars"] += 1
            continue
        units.setdefault((r["t"], b[0][i]), (b[0][i], group, got[0]))       # the first alert on a ticker for that session
    print(json.dumps({"alerts": len(alerts), "units": len(units), "dropped": dropped, **peer_verdict(units.values())}, indent=2))


asyncio.run(main())
