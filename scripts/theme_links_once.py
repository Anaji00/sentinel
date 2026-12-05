"""One hosted linker pass over the latest session, printed and not published or stored. Spends one hosted call.
Run: docker exec -i -w /app sentinel-correlation python - < scripts/theme_links_once.py"""
import asyncio
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/app")
from services.correlation import theme_watch as tw  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import theme_links as tl  # noqa: E402


async def main() -> None:
    db, redis = await get_timescale(), await get_redis()
    now = datetime.now(timezone.utc)
    closes = await tw.load_closes(db, await tw.load_history(db, await tw.load_universe(db)), now)
    news = await tw.load_news(db, now)
    seen = tw.market(closes, news, await tw.load_aliases(redis.raw))
    names, offered = tl.offer(seen["moved"], seen["said"])
    print(f"{len(seen['moved'])} unusual movers, {len(names)} with news offered, {len(offered)} headlines; people learned: {dict(list(seen['people'].items())[:8])}")

    async def never(_c) -> bool:
        return False

    watch = tw.ThemeWatch(db, redis, never)
    model = await watch._admitted()
    if model is None:
        print("not admitted (see log lines)")
        return
    answer = await watch._ask(model, tl.prompt(seen["moved"], names, offered, seen["names"]), tl.SYSTEM, tl.LinkSet, 2600)
    if answer is None:
        print("no usable answer")
        return
    good, refused = tl.checked(answer, names, offered, seen["said"], lambda a, b: tw.dc.related(closes, seen["said"], a, b))
    print("refused:", refused)
    days = max(closes["SPY"])
    for link, cited in good:
        f = tw._link_finding(link, cited, seen["moved"], closes, days)
        c = tw.cluster(f, f["write"])
        print("\n===", c.summary_headline)
        print(c.description)


asyncio.run(main())
