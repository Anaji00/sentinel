"""Read-only. Replays the ripple alerts (shared/utils/ripple.py) over recent stored headlines, with each linked stock's move that session against SPY.
Links for a day are learned only from headlines before it. No model call, nothing written.
Run: docker exec -i -w /app sentinel-agents-heavy python - [days] < scripts/replay_ripple.py
"""
import asyncio
import json
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import ripple as rp  # noqa: E402
from shared.utils.signal_store import factor_scores_key  # noqa: E402

_NEWS = """SELECT occurred_at::date AS day, headline, coalesce(primary_entity_id, '') AS entity, tags, coalesce(anomaly_score, 0) AS score, source
           FROM events WHERE type = 'headline' AND occurred_at >= $1 AND occurred_at < $2 AND headline IS NOT NULL"""


async def returns_before(db, listed, day):
    """{ticker: daily returns less SPY's} over the 60 sessions before `day`, for stocks with every one of them."""
    rows = await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day < $2 AND day > $2 - 100 ORDER BY ticker, day",
                          sorted(listed | {"SPY"}), day)
    closes = defaultdict(dict)
    for r in rows:
        closes[str(r["ticker"])][str(r["day"])[:10]] = float(r["close"])
    sessions = sorted(closes.get("SPY", {}))[-61:]
    spy = closes.get("SPY", {})
    out = {}
    for t, c in closes.items():
        if t != "SPY" and all(s in c and c[s] > 0 for s in sessions):
            out[t] = [(c[b] / c[a] - 1) - (spy[b] / spy[a] - 1) for a, b in zip(sessions, sessions[1:])]
    return out


async def main() -> None:
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    db, redis = await get_timescale(), await get_redis()
    if getattr(redis, "raw", None) is None:
        await redis.connect()
    listed = set(json.loads(await redis.raw.get(factor_scores_key("monthly")) or "{}"))
    if not listed:
        raise SystemExit("no ranked stocks stored")
    customers = defaultdict(list)
    for r in await db.query("SELECT supplier, customer_name, customer_ticker, pct FROM customer_links"):
        for key in {str(r["customer_ticker"] or "").upper(), str(r["customer_name"] or "").upper()} - {""}:
            customers[key].append((str(r["supplier"]).upper(), float(r["pct"] or 0)))
    today = datetime.now(timezone.utc).date()
    items = []
    start = today - timedelta(days=days + rp.LOOKBACK_DAYS)
    for k in range((today - start).days + 1):                     # a day at a time: the archive is large
        d = start + timedelta(days=k)
        for r in await db.query(_NEWS, datetime(d.year, d.month, d.day, tzinfo=timezone.utc), datetime(d.year, d.month, d.day, tzinfo=timezone.utc) + timedelta(days=1)):
            items.append(rp.Headline(day=date.fromisoformat(str(r["day"])[:10]), text=str(r["headline"]), entity=str(r["entity"]),
                                     tags=[str(t) for t in r["tags"] or []], score=float(r["score"]), source=str(r["source"] or "")))
    print(f"{len(items)} headlines, {len(listed)} ranked stocks, {sum(map(len, customers.values()))} customer links")
    for k in range(days, -1, -1):
        d = today - timedelta(days=k)
        alerts = rp.alerts_for(d, items, listed, customers, returns=await returns_before(db, listed, d))
        if not alerts:
            continue
        names = sorted({link["ticker"] for a in alerts for link in a["links"] + a["second"] + a["tied_today"]} | {"SPY"})
        bars = defaultdict(list)
        for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day <= $2 AND day > $2 - 10 ORDER BY ticker, day",
                                names, d):
            bars[str(r["ticker"])].append((str(r["day"])[:10], float(r["close"])))

        def ret(t):
            s = bars.get(t, [])
            return s[-1][1] / s[-2][1] - 1 if len(s) > 1 and s[-1][0] == d.isoformat() else None

        market = ret("SPY")
        moves = {t: ret(t) - market for t in names if market is not None and ret(t) is not None}
        print(f"\n===== {d.isoformat()}: {len(alerts)} alert(s)" + ("" if market is None else f", SPY {market * 100:+.1f}%"))
        for a in alerts[:5]:
            print(rp.describe(a, moves))


asyncio.run(main())
