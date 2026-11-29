"""Owner's list, 28 Nov 2026: held book names are always watched, and nothing is judged on pre-market prints."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone

from services.agents import divergence_watch as dw
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY


class _Redis:
    def __init__(self, book):
        self.book = book

    async def get(self, key):
        return json.dumps(self.book) if key == AUTO_TRADE_BOOK_KEY else None


class _Db:
    def __init__(self):
        self.liquid = [f"L{i}" for i in range(8)]
        self.asked = []

    async def query(self, sql, *args):
        self.asked.append((sql, args))
        if sql == dw._LIQUID_SQL:
            return [{"ticker": t} for t in self.liquid]
        if sql == dw._HISTORY_SQL:
            return [{"ticker": t, "day": date(2026, 11, 1) + timedelta(days=i), "close": 10.0 + i % 3} for t in args[0] for i in range(25)]
        if sql == dw._PEERS_SQL:
            return [{"ticker": "L0", "peer": "SMALL", "corr": 0.9}, {"ticker": "SMALL", "peer": "L0", "corr": 0.9}]
        if sql == dw._SIC_SQL:
            return [{"ticker": t, "sic": 3674} for t in self.liquid + ["SMALL"]]
        return []


def _built(book):
    watch = dw.DivergenceWatch(_Db(), _Redis(book))
    asyncio.run(watch._build(date(2026, 11, 30)))
    return watch


def test_a_book_name_under_the_liquidity_floor_is_watched_but_is_nobodys_reference():
    watch = _built({"long": ["small"], "short": ["L1"]})
    assert "SMALL" in watch._tickers and watch._tickers.count("L1") == 1
    assert "SMALL" in watch._refs and watch._refs["SMALL"]["industry"] == watch.db.liquid
    for ticker, refs in watch._refs.items():
        assert all("SMALL" not in members for members in refs.values()), ticker


def test_liquid_names_are_judged_the_same_with_or_without_the_extra_name():
    with_book, without = _built({"long": ["SMALL"], "short": []}), _built({})
    assert {t: with_book._refs[t] for t in with_book.db.liquid} == {t: without._refs[t] for t in without.db.liquid}


def test_nothing_is_read_or_judged_overnight():
    # 29 Nov 2026 (owner: watch more hours): the pre-market is now scanned as flags only (tests/test_phase1_29nov.py); overnight is not.
    watch = dw.DivergenceWatch(_Db(), _Redis({}))
    out = asyncio.run(watch.scan(datetime(2026, 11, 30, 7, 0, tzinfo=timezone.utc)))        # 02:00 New York, a Monday
    assert out["outside_session"] == 1 and watch.db.asked == []


def test_a_scan_after_the_open_ignores_bars_from_before_it():
    watch = dw.DivergenceWatch(_Db(), _Redis({}))
    watch._last_bar = date(2026, 11, 30)
    asyncio.run(watch.scan(datetime(2026, 11, 30, 14, 35, tzinfo=timezone.utc)))            # 09:35 New York
    args = next(a for s, a in watch.db.asked if s == dw._LAST_SQL)
    assert args[1] == datetime(2026, 11, 30, 14, 30, tzinfo=timezone.utc) and "time >= $2" in dw._LAST_SQL
