"""The daily report on each source (shared/utils/source_report.py, services/agents/source_report_job.py). Offline."""
from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone

from services.agents.source_report_job import SourceReportJob
from shared.utils import source_report as sr
from shared.utils.api_meter import DAY_KEY
from tests.collection_fakes import Redis

NOW = datetime(2026, 12, 24, 15, 7, 3, 500, tzinfo=timezone.utc)
DAY = date(2026, 12, 24)


class CountingRedis(Redis):
    async def hincrby(self, key, field, n):
        h = self.kv.setdefault(key, {})
        h[field] = h.get(field, 0) + n


def test_whose_time_an_item_carries() -> None:
    assert sr.basis_of({}, NOW, NOW + timedelta(milliseconds=2)) == "observed"
    assert sr.basis_of({}, None, NOW) == "observed"
    assert sr.basis_of({}, NOW - timedelta(minutes=4), NOW) == "source"
    assert sr.basis_of({}, datetime(2026, 12, 24, tzinfo=timezone.utc), NOW) == "source_day"
    assert sr.basis_of({"time_basis": "observed"}, NOW - timedelta(minutes=4), NOW) == "observed"       # the collector's word wins


def test_the_figures_come_from_the_counts() -> None:
    redis = CountingRedis()
    late = [sr.item_of("News_A", {}, NOW - timedelta(minutes=m), NOW, NOW) for m in (1, 2, 4, 120)]
    asyncio.run(sr.note_items(redis, late + [sr.item_of("news_a", {}, None, NOW, NOW), sr.item_of("clockless", {}, None, NOW, NOW)], NOW))
    rows = {r["source"]: r for r in sr.event_rows(redis.kv[sr.ITEMS_KEY.format(day=DAY)])}
    a = rows["news_a"]
    assert a["items"] == 5 and a["own_time_share"] == 0.8 and a["within_15m_share"] == 0.75 and 60 <= a["median_delay_sec"] <= 120
    assert rows["clockless"]["median_delay_sec"] is None and rows["clockless"]["own_time_share"] == 0.0      # unknown, not zero delay


def test_a_naive_time_and_a_down_store_never_reach_the_write_path() -> None:
    assert sr.item_of("x", None, datetime(2026, 12, 24, 15), NOW.replace(tzinfo=None), NOW).basis == "source"
    redis = CountingRedis()
    redis.hincrby = None
    asyncio.run(sr.note_items(redis, [sr.item_of("x", {}, None, NOW, NOW)], NOW))


def test_refused_calls_are_counted_by_provider() -> None:
    got = sr.api_rows({b"collector-tradfi|data.alpaca.markets|2xx": b"900", "collector-tradfi|data.alpaca.markets|429": "12",
                       "collector-tradfi|data.alpaca.markets|error": 3})
    assert got == [{"service": "collector-tradfi", "host": "data.alpaca.markets", "calls": 915, "refused": 12, "failed": 3}]


def test_every_section_names_feeds_the_report_can_have() -> None:
    tables = {f.table for f in sr.TABLE_FEEDS}
    for section, feeds in sr.STOCK_SECTIONS.items():
        assert feeds and all(f in tables or f in ("sec_edgar", "sec_form4") for f in feeds), section


def test_days_are_reported_once_and_caught_up() -> None:
    assert sr.days_due([date(2026, 12, 22)], DAY) == [date(2026, 12, 21), date(2026, 12, 23)]


def test_a_day_is_written_even_when_one_table_cannot_be_read() -> None:
    class Db:
        def __init__(self):
            self.many = []

        async def query(self, sql, *_a):
            if "FROM short_interest" in sql:
                raise RuntimeError("no such table")
            return [{"items": 7, "newest_at": NOW.isoformat()}]          # as the database layer returns a time

        async def execute_many(self, sql, rows):
            self.many.append((sql, rows))
    redis, db = CountingRedis(), Db()
    asyncio.run(sr.note_items(redis, [sr.item_of("sec_edgar", {}, NOW - timedelta(minutes=3), NOW, NOW)], NOW))
    redis.kv[DAY_KEY.format(day=DAY)] = {"collector-tradfi|data.alpaca.markets|429": 4}
    redis.kv["sentinel:sources:share_read"] = {"option_chains": '{"read": 90, "total": 100, "complete": false}'}
    assert asyncio.run(SourceReportJob(db, redis).report(DAY)) == len(sr.TABLE_FEEDS) - 1 + 2
    assert "api_calls_daily" in db.many[0][0] and "source_report_daily" in db.many[1][0]      # the source rows mark the day done, so they go last
    rows = {r[1]: r for r in db.many[1][1]}
    assert rows["sec_edgar"][2:4] == ("event", 1) and rows["option_chains"][-3:] == (90, 100, True) and "short_interest" not in rows
    # The insert takes a time, not text: with text in it no day was ever stored (26 to 30 Dec 2026).
    assert rows["daily_bars"][7] == NOW and all(r[7] is None or isinstance(r[7], datetime) for r in rows.values())


def test_a_table_with_no_rows_has_no_newest_time() -> None:
    class Db:
        async def query(self, _sql, *_a):
            return [{"items": 0, "newest_at": None}]
    assert all(r["newest_at"] is None and r["items"] == 0 for r in asyncio.run(SourceReportJob(Db())._tables(DAY)))
