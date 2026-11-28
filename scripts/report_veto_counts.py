"""B2 (27 Nov 2026), read-only: how often the trader's two risk-off vetoes fire on each side of the book. Writes nothing and touches no order.

Two views, each counting a name once per veto type:
  * the vetoes recorded in the stored book since its last rebuild (what the trader actually applied), by side and by type;
  * a replay of the same rules (shared/utils/auto_trade.veto_names) over the last N days of 8-K events and divergence alerts against the book's names, to show how often
    each type would fire, since the book only keeps the first reason a name was vetoed for.
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - [days, default 30] < scripts/report_veto_counts.py
"""
import asyncio
import json
import re
import sys

sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY  # noqa: E402
from shared.utils.veto_counts import count_by_side, replay_counts  # noqa: E402

_ITEM = re.compile(r"\b(\d\.\d\d):")
_EIGHT_K = """
    SELECT primary_entity_id AS ticker, summary FROM events
    WHERE type = 'filing' AND summary LIKE 'Material 8-K Event%' AND created_at > NOW() - make_interval(days => $2) AND primary_entity_id = ANY($1::text[])
"""
_DIVERGENCE = """
    SELECT primary_entity_id AS ticker, (metrics_summary->>'return')::float AS ret, (metrics_summary->>'z')::float AS z FROM correlations
    WHERE rule_id IN ('DIVERGENCE_NEWS', 'DIVERGENCE_UNEXPLAINED') AND detected_at > NOW() - make_interval(days => $2) AND primary_entity_id = ANY($1::text[])
"""


async def main(days: int) -> None:
    db, raw = await get_timescale(), (await get_redis()).raw
    book = json.loads(await raw.get(AUTO_TRADE_BOOK_KEY) or "{}")
    longs, shorts = book.get("long") or [], book.get("short") or []
    if not (longs or shorts):
        print("no stored book")
        return
    names = [str(t).upper() for t in longs + shorts]
    eight = [{"ticker": r["ticker"], "items": _ITEM.findall(str(r["summary"] or ""))} for r in await db.query(_EIGHT_K, names, days) or []]
    divs = [dict(r) for r in await db.query(_DIVERGENCE, names, days) or []]
    print(json.dumps({"book_rebalanced_on": book.get("rebalanced_on"), "names": {"long": len(longs), "short": len(shorts)},
                      "applied_since_rebuild": count_by_side(book.get("vetoes") or {}, longs, shorts),
                      f"replay_last_{days}_days": replay_counts(longs, shorts, eight, divs)}, indent=1))


asyncio.run(main(int(next((a for a in sys.argv[1:] if a.isdigit()), 30))))
