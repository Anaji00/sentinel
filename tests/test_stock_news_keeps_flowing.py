"""Stock news stopped reaching the rules on 26 December 2026 and nothing said so. The Kafka batch and the news scorer share one read of the recent
window; when the batch ended first it cancelled that read, which ended the scorer's task as well."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone

import pytest

from services.correlation import stock_news_scorer as sns
from services.correlation.event_store import EventStore
from shared.utils import quiet_failures
from shared.utils.tasks import safe_create_task


class _Raw:
    """A window whose read waits until the test lets it through."""

    def __init__(self) -> None:
        self.go, self.reading = asyncio.Event(), asyncio.Event()

    async def zrange(self, *_a, offset: int = 0, **_k):
        self.reading.set()
        await self.go.wait()
        row = json.dumps({"event_id": "e1", "type": "headline", "anomaly_score": 0.6, "tags": [], "region": None, "entity_id": "ACME"})
        return [] if offset else [(row, time.time() - 60)]


class _Redis:
    def __init__(self) -> None:
        self.raw = _Raw()


def test_a_reader_outlives_the_batch_whose_read_it_shares() -> None:
    async def go() -> None:
        store = EventStore(_Redis(), None)
        with store.one_window():
            reader = asyncio.create_task(store.get_recent(["headline"]))
            await store._redis.raw.reading.wait()
        await asyncio.sleep(0)
        store._redis.raw.go.set()
        assert [r["event_id"] for r in await reader] == ["e1"]
    asyncio.run(go())


def test_a_task_ended_by_somebody_elses_cancellation_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    async def go() -> None:
        shared = asyncio.ensure_future(asyncio.sleep(60))

        async def waits() -> None:
            await asyncio.shield(shared)
        leaked, stopped = safe_create_task(waits(), name="leaked"), safe_create_task(asyncio.sleep(60), name="stopped")
        await asyncio.sleep(0)
        stopped.cancel()
        shared.cancel()
        await asyncio.gather(leaked, stopped, return_exceptions=True)
        await asyncio.sleep(0)
    with caplog.at_level(logging.ERROR, logger="sentinel.tasks"):
        asyncio.run(go())
    said = [r.getMessage() for r in caplog.records]
    assert len(said) == 1 and "'leaked'" in said[0], "a task that was told to stop is not a fault"


class _Db:
    def __init__(self, ages_h: list) -> None:
        now = datetime.now(timezone.utc)
        self.waiting = [{"id": i, "created_at": (now - timedelta(hours=h)).isoformat(), "symbols": ["ACME"], "headline": f"Acme cuts its outlook {i}"}
                        for i, h in enumerate(ages_h)]
        self.wrote: list = []

    async def query(self, _sql, *_a):
        rows, self.waiting = self.waiting, []
        return rows

    async def query_one(self, *_a):
        return None

    async def execute_many(self, sql, rows):
        self.wrote.append((sql, rows))


def _scorer(on_live, steps: list) -> sns.StockNewsScorer:
    scorer = sns.StockNewsScorer(on_live=on_live)
    scorer.score = lambda headlines: [(0.01, 0.97, 0.02)] * len(headlines)

    async def embed(_rows, _cut) -> int:
        steps.append("embedded")
        return 0
    scorer._embed_live = embed
    return scorer


def test_a_backlog_is_archived_and_raises_nothing() -> None:
    async def go() -> None:
        told: list = []

        async def on_live(events) -> None:
            told.extend(events)
        db = _Db([0.1, 7, 30, 100])
        assert await _scorer(on_live, []).run_once(db) == 4
        by = {sql: rows for sql, rows in db.wrote}
        assert len(told) == len(by[sns._EVENT_SQL]) == 1 and len(by[sns._ARCHIVE_SQL]) == 3
    asyncio.run(go())


def test_rules_that_never_answer_are_given_up_and_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sns, "RULES_LIMIT_SEC", 0.02)

    async def go() -> None:
        steps: list = []

        async def on_live(_events) -> None:
            steps.append("rules")
            await asyncio.Event().wait()
        db = _Db([0.1, 30])
        assert await _scorer(on_live, steps).run_once(db) == 2
        assert steps == ["embedded", "rules"] and any(sql is sns._ARCHIVE_SQL for sql, _ in db.wrote), "the rest is stored before the rules run"
    asyncio.run(go())
    assert quiet_failures.snapshot()["correlation.stock_news_scorer.rules_stuck"]["count"] == 1


def test_the_loop_goes_on_after_a_cancelled_or_stuck_pass_and_still_stops_when_told(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sns, "PASS_LIMIT_SEC", 0.02)
    naps, real_sleep = [], asyncio.sleep

    async def nap(sec: float) -> None:
        naps.append(sec)
        await real_sleep(0)

    async def no_db() -> None:
        return None

    async def go() -> None:
        monkeypatch.setattr(sns.asyncio, "sleep", nap)
        monkeypatch.setattr(sns, "get_timescale", no_db)
        scorer, passes, third = sns.StockNewsScorer(), [], asyncio.Event()

        async def run_once(_db) -> int:
            passes.append(1)
            if len(passes) == 1:
                raise asyncio.CancelledError
            if len(passes) == 3:
                third.set()
            await asyncio.Event().wait()
            return 0
        scorer.run_once = run_once
        task = asyncio.create_task(scorer.run_forever())
        await asyncio.wait_for(third.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    asyncio.run(go())
    seen = quiet_failures.snapshot()
    assert seen["correlation.stock_news_scorer.cancelled_inside"]["count"] == 1 and seen["correlation.stock_news_scorer.pass_stuck"]["count"] == 1
