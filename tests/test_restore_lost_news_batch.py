"""The repair for the batch of 30 December 2026: only what the scorer would have kept, into the history, once."""
import asyncio
from datetime import datetime, timedelta, timezone

from scripts import restore_lost_news_batch as rb
from services.correlation import stock_news_scorer as sns
from shared.db import TimescaleClient

START = datetime(2026, 12, 30, 23, 4, 47, tzinfo=timezone.utc)
END = START + timedelta(seconds=1)


def _row(i, symbols=("ACME",), positive=0.01, negative=0.97):
    return {"id": i, "headline": f"Acme cuts its outlook {i}", "symbols": list(symbols), "created_at": START - timedelta(hours=1),
            "positive": positive, "negative": negative, "neutral": round(1 - positive - negative, 4)}


class _Db:
    def __init__(self, rows, events=()):
        self.rows, self.events, self.archive, self.writes = rows, set(events), {}, []

    async def query(self, sql, *args):
        if sql == rb._BATCH_SQL:
            assert args == (START, END)
            return [TimescaleClient._sanitize_row(None, r) for r in self.rows]        # times come back as text
        have = self.events if sql == rb._EVENTS_SQL else set(self.archive)
        return [{"id": i} for i in args[0] if i in have]

    async def execute_many(self, sql, rows):
        self.writes.append(sql)
        self.archive.update({r[0]: r for r in rows})


def _run(db, expect=0, apply=False):
    return asyncio.run(rb.run(db, START, END, expect, apply))


def _db():
    return _Db([_row(1), _row(2), _row(3, positive=0.05, negative=0.05), _row(4, symbols=("A", "B", "C", "D")), _row(5)], events=[rb.event_id(5)])


def test_only_the_lost_articles_go_to_the_history_and_only_once(monkeypatch, capsys):
    monkeypatch.setattr(sns, "LIVE_EVENT_MAX_AGE_HOURS", sns.LIVE_EVENT_MAX_AGE_HOURS)
    db = _db()
    assert _run(db) == 0 and not db.writes
    assert "5 articles in the batch, 4 stored nowhere: 2 left out by design, 2 lost" in capsys.readouterr().out
    assert _run(db, expect=62, apply=True) == 1 and not db.writes
    assert _run(db, expect=2, apply=True) == 0
    assert db.writes == [sns._ARCHIVE_SQL], "an hour-old article is history here, never an event"
    assert set(db.archive) == {rb.event_id(1), rb.event_id(2)} and db.archive[rb.event_id(1)][2] == START - timedelta(hours=1)
    assert _run(db, expect=0, apply=True) == 0 and len(db.writes) == 1, "a second run finds nothing"


def test_the_ids_are_the_scorers_own(monkeypatch):
    monkeypatch.setattr(sns, "LIVE_EVENT_MAX_AGE_HOURS", 0)
    [row] = asyncio.run(rb.history_rows([_row(7)]))
    assert row[0] == rb.event_id(7) and row[1] == sns.sn.EVENT_SOURCE and row[7]["news_id"] == 7
