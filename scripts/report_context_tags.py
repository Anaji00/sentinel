"""Read-only. The stock agent's model calls with and without other agents' text in the prompt (shared/utils/context_tag.py): beta-adjusted excess signed by
direction, one value per entry session. An observation, not a test.
Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/report_context_tags.py
"""
import asyncio
import json
import sys
from collections import defaultdict
from datetime import date

sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import context_tag  # noqa: E402
from shared.utils.excess_return import aligned_window, direction_sign  # noqa: E402
from shared.utils.grades_v2 import tstat  # noqa: E402


def text(v):
    return v.decode() if isinstance(v, bytes) else v


async def main() -> None:
    db, redis = await get_timescale(), await get_redis()
    if getattr(redis, "raw", None) is None:
        await redis.connect()
    tags = {text(k): json.loads(text(v)) for k, v in (await redis.raw.hgetall(context_tag.TAGS_KEY)).items()}
    print("tagged calls", len(tags), "| answers", {text(k): int(v) for k, v in (await redis.raw.hgetall(context_tag.ANSWERS_KEY)).items()})
    if not tags:
        return
    spy = sorted({date.fromisoformat(str(r["day"])[:10]) for r in await db.query("SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day > CURRENT_DATE - 400")})
    rows = await db.query("SELECT prediction_id, agent_name, direction, horizon_hours, occurred_at, excess_beta FROM agent_predictions "
                          "WHERE prediction_id = ANY($1::text[])", sorted(tags))
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        sign = direction_sign(r["direction"])
        window = aligned_window(r["occurred_at"], int(r["horizon_hours"]), spy)
        if sign is None or r["excess_beta"] is None or window is None:
            continue
        groups[(r["agent_name"], context_tag.group_of(tags[str(r["prediction_id"])]))][window[0]].append(sign * float(r["excess_beta"]))
    for (agent, group), days in sorted(groups.items()):
        means = [sum(v) / len(v) for v in days.values()]
        t = tstat(means)
        print(f"  {agent:34} {group:9} calls {sum(map(len, days.values())):5} sessions {len(days):3} mean {1e4 * sum(means) / len(means):+6.0f} bps"
              f" t {'-' if t is None else round(t, 2)}")


asyncio.run(main())
