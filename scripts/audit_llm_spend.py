"""Read-only. Hosted and local model usage per consumer over the last N complete days (Redis sentinel:llm_usage:<day>, fields consumer|model|unit).
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/audit_llm_spend.py"""
import asyncio, sys
from collections import defaultdict
from datetime import date, timedelta
sys.path.insert(0, "/app")
from shared.db import get_redis

DAYS = ["2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20", "2026-11-23"]  # full weekdays the host was awake


async def main() -> None:
    raw = getattr(await get_redis(), "raw", None)
    agg: dict = defaultdict(lambda: defaultdict(int)); units = set(); seen = []
    for d in DAYS:
        h = await raw.hgetall(f"sentinel:llm_usage:{d}")
        if h:
            seen.append(d)
        for k, v in h.items():
            c, m, u = (k.decode() if isinstance(k, bytes) else k).split("|")
            local = "local" if (":" in m and "/" not in m) else "hosted"
            agg[(c, local)][u] += int(v); units.add(u)
    n = max(1, len(seen))
    print("days used", seen, "units", sorted(units))
    print("consumer | where | per weekday: calls | in tok | out tok | seconds")
    for (c, w), u in sorted(agg.items(), key=lambda kv: -(kv[1]["in"] + kv[1]["out"])):
        calls = u.get("calls") or u.get("n") or u.get("req") or 0
        print(c, "|", w, "|", round(calls / n, 1), "|", round(u["in"] / n), "|", round(u["out"] / n), "|", round(u["ms"] / 1000 / n))

asyncio.run(main())
