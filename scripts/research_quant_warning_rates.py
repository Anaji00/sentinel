"""Read-only base rates for B1 risk-review warnings. It reads no prices and no returns. From the stored 8-K archive (signal_event_archive) it counts,
over the last 365 days and for the tickers in the stored monthly factor scores (the model's universe) and the stored B1 book, how many distinct
ticker-weeks carry each 8-K item, and the table's text fields available. No writes, no model calls.
Run: MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/research_quant_warning_rates.py
"""
import asyncio
import json
import sys

sys.path.insert(0, "/app")
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY, factor_scores_key  # noqa: E402


async def main() -> None:
    db, redis = await get_timescale(), await get_redis()
    raw = getattr(redis, "raw", redis)
    scored = sorted(str(t).upper() for t in json.loads(await raw.get(factor_scores_key("monthly")) or "{}"))
    book = json.loads(await raw.get(AUTO_TRADE_BOOK_KEY) or "{}")
    cols = [c["column_name"] for c in await db.query("SELECT column_name FROM information_schema.columns WHERE table_name = 'signal_event_archive' ORDER BY ordinal_position") or []]
    print("columns", cols)
    book_names = sorted({str(t).upper() for t in book.get("long", []) + book.get("short", [])})
    for r in await db.query("SELECT source, summary FROM signal_event_archive WHERE source = 'sec_edgar_history' AND type = 'filing' ORDER BY occurred_at DESC LIMIT 2") or []:
        print(r["source"], str(r["summary"])[:300])
    patterns = {"3.01 delisting": r"\m3\.01\M", "3.02 unregistered sale": r"\m3\.02\M", "4.02 non-reliance": r"\m4\.02\M", "4.01 auditor change": r"\m4\.01\M",
                "5.02 officer change": r"\m5\.02\M", "2.06 impairment": r"\m2\.06\M", "1.03 bankruptcy": r"\m1\.03\M", "2.04 debt acceleration": r"\m2\.04\M"}
    forms = {"424B5 shelf takedown": ["form:424B5"], "S-3 / S-3ASR": ["form:S-3", "form:S-3ASR"], "NT late filing": ["form:NT 10-K", "form:NT 10-Q"], "guidance lowered (model-read)": ["guidance_lowered"]}
    for label, group in (("scored universe", scored), ("current book", book_names)):
        for name, rx in patterns.items():
            r = await db.query("""SELECT count(DISTINCT (primary_entity_id, date_trunc('week', occurred_at))) tw, count(DISTINCT primary_entity_id) names, min(occurred_at)::date first
                FROM signal_event_archive WHERE type = 'filing' AND source IN ('sec_edgar','sec_edgar_history') AND occurred_at > NOW() - INTERVAL '365 days'
                AND primary_entity_id = ANY($1::text[]) AND summary ~ $2 AND summary ILIKE '%8-K%'""", group, rx)
            print(label, "|", name, "| ticker-weeks", r[0]["tw"], "names", r[0]["names"], "first", r[0]["first"])
        for name, tags in forms.items():
            r = await db.query("""SELECT count(DISTINCT (primary_entity_id, date_trunc('week', occurred_at))) tw, count(DISTINCT primary_entity_id) names, min(occurred_at)::date first
                FROM signal_event_archive WHERE occurred_at > NOW() - INTERVAL '365 days' AND primary_entity_id = ANY($1::text[]) AND tags && $2::text[]""", group, tags)
            print(label, "|", name, "| ticker-weeks", r[0]["tw"], "names", r[0]["names"], "first", r[0]["first"])
    print("scored", len(scored), "book long", len(book.get("long", [])), "short", len(book.get("short", [])))


asyncio.run(main())
