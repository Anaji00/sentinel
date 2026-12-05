"""One hosted write-up for the latest session's semiconductor (or first) finding, printed and not published or stored. Spends one hosted call.
Run: docker exec -i -w /app sentinel-correlation python - < scripts/theme_write_once.py"""
import asyncio
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/app")
from services.correlation import theme_watch as tw  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402


async def main() -> None:
    db, redis = await get_timescale(), await get_redis()
    now = datetime.now(timezone.utc)
    closes = await tw.load_closes(db, await tw.load_history(db, await tw.load_universe(db)), now)
    found = tw.findings(closes, await tw.load_news(db, now), await tw.load_aliases((await get_redis()).raw))
    want = sys.argv[1] if len(sys.argv) > 1 else "semis"
    f = next((x for x in found if x["what"].startswith(want)), found[0] if found else None)
    if f is None:
        print("nothing to write about")
        return

    async def never(_c) -> bool:
        return False

    watch = tw.ThemeWatch(db, redis, never)
    write = await watch.write_up(f)
    if write is None:
        print("no write-up (see the log lines above)")
        return
    c = tw.cluster(f, write, tw.scenario_history(f, write, closes))
    print(c.summary_headline)
    print(c.description)


asyncio.run(main())
