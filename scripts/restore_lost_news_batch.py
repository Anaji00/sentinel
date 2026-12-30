"""Puts the articles of one interrupted stock news batch into the news history (signal_event_archive). Dry run unless --apply.

On 30 Dec 2026 the scorer stopped after it had marked a batch as scored and before it stored the older articles, so nothing picks them up again. This
stores the articles scored between --from and --to that are in neither events nor signal_event_archive and that the scorer would have kept, with the
tone already on their row. The scorer keeps only strongly toned articles about one or two stocks, so most of a batch is stored nowhere by design.
History only: it writes no event, tells no rule, changes no row of stock_news, and adds nothing to the daily embedding sums (adding to them twice
could not be undone). With --apply it stops unless exactly --expect articles would be
written; take that number from the dry run. Running it again finds none.
Run: docker exec -i -w /app sentinel-correlation python - --from 2026-12-30T23:04:47Z --to 2026-12-30T23:04:48Z [--expect N --apply] < scripts/restore_lost_news_batch.py
"""
import argparse
import asyncio
import sys
import uuid
from datetime import datetime, timezone
from typing import Any, List, Mapping, Sequence, Tuple

sys.path.insert(0, "/app")

_BATCH_SQL = """
    SELECT id, headline, symbols, created_at, positive, negative, neutral FROM stock_news
    WHERE scored_at >= $1 AND scored_at < $2 ORDER BY id
"""
_EVENTS_SQL = "SELECT event_id::text AS id FROM events WHERE event_id = ANY($1::uuid[])"
_ARCHIVE_SQL = "SELECT event_id::text AS id FROM signal_event_archive WHERE event_id::text = ANY($1::text[])"


def event_id(article_id: Any) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"alpaca-news:{article_id}"))


async def lost_articles(db: Any, start: datetime, end: datetime) -> Tuple[int, List[Mapping[str, Any]]]:
    rows = await db.query(_BATCH_SQL, start, end) or []
    ids = [event_id(r["id"]) for r in rows]
    stored = {r["id"] for sql in (_EVENTS_SQL, _ARCHIVE_SQL) for r in await db.query(sql, ids) or []}
    return len(rows), [r for r, eid in zip(rows, ids) if eid not in stored]


class _HistoryOnly:
    """What the scorer sees: the lost articles, and a database that keeps only the history rows it makes from them."""

    def __init__(self, rows: Sequence[Mapping[str, Any]], archive_sql: str) -> None:
        self.rows, self.archive_sql, self.history = list(rows), archive_sql, []

    async def query(self, _sql: str, *_a: Any) -> List[Mapping[str, Any]]:
        return self.rows

    async def execute_many(self, sql: str, rows: Sequence[Tuple[Any, ...]]) -> None:
        if sql == self.archive_sql:
            self.history.extend(rows)


async def history_rows(rows: Sequence[Mapping[str, Any]]) -> List[Tuple[Any, ...]]:
    """The rows the scorer itself would have stored, made by its own code from the scores already kept."""
    from services.correlation import stock_news_scorer as sns
    sns.LIVE_EVENT_MAX_AGE_HOURS = 0                       # every article is history, however new
    scorer = sns.StockNewsScorer()                         # no embedding and no rules
    scorer.score = lambda _headlines: [(float(r["positive"]), float(r["negative"]), float(r["neutral"])) for r in rows]
    db = _HistoryOnly(rows, sns._ARCHIVE_SQL)
    await scorer.run_once(db)
    return db.history


async def run(db: Any, start: datetime, end: datetime, expect: int, apply: bool) -> int:
    from services.correlation.stock_news_scorer import _ARCHIVE_SQL as insert
    batch, lost = await lost_articles(db, start, end)
    rows = await history_rows(lost) if lost else []
    print(f"{batch} articles in the batch, {len(lost)} stored nowhere: {len(lost) - len(rows)} left out by design, {len(rows)} lost")
    for row in rows:
        print(f"  {row[0]}  {row[2]:%d %b %H:%M}Z  {row[6]:<6} {row[3][:90]}")
    if not apply:
        print("Dry run: nothing written.")
        return 0
    if len(rows) != expect:
        print(f"Stopped: expected {expect} lost articles, found {len(rows)}. Nothing written.")
        return 1
    if rows:
        await db.execute_many(insert, rows)
    left = await history_rows((await lost_articles(db, start, end))[1])
    print(f"Written {len(rows) - len(left)}; {len(left)} still lost. To undo, delete the ids above from signal_event_archive.")
    return 0


def _time(text: str) -> datetime:
    at = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


async def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--from", dest="start", type=_time, required=True)
    p.add_argument("--to", dest="end", type=_time, required=True)
    p.add_argument("--expect", type=int, default=0)
    p.add_argument("--apply", action="store_true")
    a = p.parse_args()
    from shared.db import get_timescale
    return await run(await get_timescale(), a.start, a.end, a.expect, a.apply)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
