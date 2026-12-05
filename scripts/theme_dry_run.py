"""Read-only. What theme watch would say about a session, without publishing, storing or calling a model.
Run: docker exec -i -w /app sentinel-correlation python - < scripts/theme_dry_run.py"""
import asyncio
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/app")
from services.correlation import theme_watch as tw  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402


async def main() -> None:
    db = await get_timescale()
    now = datetime.now(timezone.utc)
    closes = await tw.load_closes(db, await tw.load_history(db, await tw.load_universe(db)), now)
    found = tw.findings(closes, await tw.load_news(db, now), await tw.load_aliases((await get_redis()).raw))
    print(f"{len(found)} findings for the latest session")
    for f in found:
        c = tw.cluster(f, None)
        print(f"\n=== [{c.alert_tier.name if hasattr(c.alert_tier, 'name') else c.alert_tier}] {c.rule_name}\n{c.summary_headline}\n{c.description}")


asyncio.run(main())
