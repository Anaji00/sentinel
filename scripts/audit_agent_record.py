"""Read-only. Calls that never reach agent_predictions: per-agent unresolvable counters and open/expiring Redis records, plus resolved rows per day.
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/audit_agent_record.py"""
import asyncio, json, sys
from collections import Counter
from datetime import datetime, timezone
sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale


async def main() -> None:
    r = await get_redis(); raw = getattr(r, "raw", r); db = await get_timescale()
    unres: Counter = Counter(); days: dict = {}
    async for k in raw.scan_iter(match="sentinel:scorecard:*:unresolvable:*", count=500):
        k = k.decode() if isinstance(k, bytes) else k
        parts = k.split(":"); unres[parts[2]] += int(await raw.get(k) or 0); days.setdefault(parts[2], []).append(parts[-1])
    rows = await db.query("SELECT split_part(agent_name,'.',1) a, count(*) n FROM agent_predictions WHERE resolved_at > NOW() - INTERVAL '30 days' GROUP BY 1")
    res = {x["a"]: int(x["n"]) for x in rows}
    print("agent | resolved rows 30d | unresolvable sweep hits 30d (counts every 15-min retry) | days with hits")
    for a in sorted(set(unres) | set(res)):
        print(a, "|", res.get(a, 0), "|", unres.get(a, 0), "|", len(days.get(a, [])))
    now = datetime.now(timezone.utc); state: Counter = Counter(); ex = []
    async for k in raw.scan_iter(match="sentinel:predictions:*", count=500):
        try:
            d = json.loads(await raw.get(k))
        except Exception:
            continue
        if not isinstance(d, dict) or "created_at" not in d:
            continue
        c = datetime.fromisoformat(d["created_at"]); c = c if c.tzinfo else c.replace(tzinfo=timezone.utc)
        due = (now - c).total_seconds() > (d.get("time_horizon_hours") or 0) * 3600
        key = "resolved" if d.get("verified") else ("due_unscored" if due else "open")
        state[(d.get("agent_name"), d.get("prediction_kind"), key)] += 1
    for k, v in sorted(state.items(), key=str):
        print(k, v)

asyncio.run(main())
