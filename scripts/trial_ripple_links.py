"""One trial of model-proposed links for one day's top ripple alert: ONE hosted call, nothing stored, no job switched on (owner, 5 Dec 2026: "we may need
llms calls for this"). Never the local model: a hosted model that is unavailable raises.
Run: docker exec -i -w /app sentinel-agents-heavy sh -c 'cat > /tmp/t.py && python /tmp/t.py 2026-12-04' < scripts/trial_ripple_links.py
"""
import asyncio
import json
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import aiohttp

sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import ripple as rp  # noqa: E402
from shared.utils.ollama import OllamaClient  # noqa: E402
from shared.utils.signal_store import factor_scores_key  # noqa: E402

MODEL = "groq/openai/gpt-oss-120b"
_NEWS = ("SELECT headline, coalesce(primary_entity_id, '') AS entity, tags, coalesce(anomaly_score, 0) AS score FROM events "
         "WHERE type = 'headline' AND occurred_at >= $1 AND occurred_at < $2 AND headline IS NOT NULL")
_BARS = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day <= $2 AND day > $2 - 100 ORDER BY ticker, day"


async def main() -> None:
    day = date.fromisoformat(sys.argv[1])
    db, redis = await get_timescale(), await get_redis()
    if getattr(redis, "raw", None) is None:
        await redis.connect()
    listed = set(json.loads(await redis.raw.get(factor_scores_key("monthly")) or "{}"))
    items = []
    for k in range(rp.LOOKBACK_DAYS + 1):
        d = day - timedelta(days=k)
        start = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        for r in await db.query(_NEWS, start, start + timedelta(days=1)):
            items.append(rp.Headline(day=d, text=str(r["headline"]), entity=str(r["entity"]), tags=[str(t) for t in r["tags"] or []], score=float(r["score"])))
    closes = defaultdict(dict)
    for r in await db.query(_BARS, sorted(listed | {"SPY"}), day):
        closes[str(r["ticker"])][str(r["day"])[:10]] = float(r["close"])
    spy = closes["SPY"]
    sessions = sorted(s for s in spy if s < day.isoformat())[-61:]

    def excess(t, a, b):
        c = closes.get(t, {})
        return (c[b] / c[a] - 1) - (spy[b] / spy[a] - 1) if a in c and b in c else None

    history = {t: [excess(t, a, b) for a, b in zip(sessions, sessions[1:])] for t in closes if t != "SPY" and all(s in closes[t] for s in sessions)}
    alerts = rp.alerts_for(day, items, listed, returns=history)
    if not alerts:
        raise SystemExit("no alert that day")
    alert = alerts[0]
    today = sorted((i for i in rp.mentions(alert["anchor"], [i for i in items if i.day == day])), key=lambda i: -i.score)
    headlines = list(dict.fromkeys(i.text for i in today))[: rp.PROMPT_HEADLINES]
    async with aiohttp.ClientSession() as session:
        llm = OllamaClient(session, model=MODEL, redis_client=redis, service_name="ripple_trial")
        answer = await llm.infer(rp.PROPOSE_SYSTEM, rp.propose_prompt(alert, headlines), rp.Proposals, temperature=0.2, model=MODEL, max_retries=1,
                                 num_predict=2200, fallback_model=None)
    kept, refused = rp.vet(answer.links, headlines, alert, listed, history)
    after = [s for s in sorted(spy) if s <= day.isoformat()][-2:]
    print(f"{alert['anchor']} {day}: proposed {len(answer.links)}, accepted {len(kept)}, refused {refused}")
    for k in kept:
        move = excess(k["ticker"], *after) if after[-1] == day.isoformat() else None
        print(f"  {k['ticker']:6} {'n/a' if move is None else f'{move * 100:+.1f}%'} corr before {k['prior_correlation']} "
              f"{'price-backed' if k['price_backed'] else 'unproven':12} {k['relation']:11} {k['effect']:7} {k['mechanism'][:110]}")
    moved = [excess(k["ticker"], *after) for k in kept]
    for label, flag in (("price-backed", True), ("unproven", False)):
        v = [m for m, k in zip(moved, kept) if k["price_backed"] is flag and m is not None]
        if v:
            print(f"  average that session, {label}: {sum(v) / len(v) * 100:+.1f}% against the market ({len(v)} stocks)")


asyncio.run(main())
