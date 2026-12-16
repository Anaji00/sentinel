"""services/api_gateway/routes/stock_story.py: bounded reads of the subject board's daily counts, honest about gaps."""

from __future__ import annotations

import asyncio
from datetime import date, timedelta
from typing import Any, Dict, List

import pytest
from fastapi import HTTPException

from services.api_gateway.routes import stock_story as route

DAY = date(2026, 12, 14)


class FakeDb:
    """Answers each query by the table it names; a table in `broken` raises."""

    def __init__(self, rows: Dict[str, List[dict]], broken: tuple = ()) -> None:
        self.rows, self.broken, self.sql = rows, broken, []

    async def query(self, sql: str, *args: Any) -> List[dict]:
        self.sql.append(sql)
        table = next(t for t in ("subject_readings r", "subject_readings", "daily_bars", "earnings_estimates",
                                 "earnings_surprises", "events") if t in sql)
        if table in self.broken:
            raise RuntimeError("down")
        return self.rows.get(table, [])


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_retail_attention_stays_record_only() -> None:
    # 16 Dec 2026: tests/test_retail_attention.py holds that table record-only until a consumer has a pre-registered test.
    assert "retail_attention" not in open(route.__file__, encoding="utf-8").read()


def test_every_query_is_bounded_and_none_counts_the_event_archive() -> None:
    for name in ("_LANES_SQL", "_CLOSES_SQL", "_EARNINGS_SQL", "_DAY_SQL", "_PULSE_SQL", "_SECTOR_SQL", "_BEATS_SQL"):
        sql = getattr(route, name)
        assert "LIMIT" in sql, name
        assert "count(" not in sql.lower(), name
    assert "primary_entity_id = $1" in route._DAY_SQL and "+ 1" in route._DAY_SQL


def test_story_keeps_missing_figures_missing_and_names_a_failed_part() -> None:
    db = FakeDb({
        "subject_readings": [{"day": DAY, "kind": "headline", "events": 25, "expected": 3.1, "surprise": 4.2},
                             {"day": DAY - timedelta(days=1), "kind": "headline", "events": 2, "expected": None, "surprise": float("nan")}],
        "daily_bars": [{"day": DAY, "close": 180.5}, {"day": DAY, "close": None}],
        "earnings_estimates": [{"report_date": DAY, "eps_actual": None, "eps_estimate": 1.2}],
    }, broken=("earnings_estimates",))
    out = run(route.stock_story("nvda", days=90, user={}, db=db, redis=None))
    assert out["ticker"] == "NVDA" and out["unavailable"] == ["earnings"]
    lane = out["lanes"][0]
    assert lane["kind"] == "headline" and [c["day"] for c in lane["cells"]] == [str(DAY - timedelta(days=1)), str(DAY)]
    assert lane["cells"][0]["expected"] is None and lane["cells"][0]["surprise"] is None
    assert out["closes"] == [{"day": str(DAY), "close": 180.5}]
    assert out["earnings"] == []
    assert db.sql and all("subject = $1" in s for s in db.sql if "subject_readings" in s)


def test_pulse_folds_sectors_and_leaves_out_unknown_ones() -> None:
    db = FakeDb({
        "subject_readings": [{"day": DAY, "kind": "filing", "events": 40, "expected": 20, "surprise": 3.0}],
        "subject_readings r": [{"day": DAY, "sic": 3674, "events": 10, "expected": 4}, {"day": DAY, "sic": 3672, "events": 5, "expected": 1},
                               {"day": DAY, "sic": None, "events": 99, "expected": 1}],
    })
    out = run(route.market_pulse(days=30, user={}, db=db, redis=None))
    assert out["kinds"][0]["kind"] == "filing" and out["unavailable"] == []
    assert all(lane["kind"] != "Other" for lane in out["sectors"])
    total = sum(c["events"] for lane in out["sectors"] for c in lane["cells"])
    assert total == 15


def test_beats_keeps_four_per_stock_and_skips_bad_tickers() -> None:
    rows = [{"ticker": "AAPL", "period": DAY - timedelta(days=90 * i), "surprise_pct": 2.0 - i} for i in range(6)]
    db = FakeDb({"earnings_surprises": rows})
    out = run(route.earnings_beats(tickers="aapl, not a ticker!,", user={}, db=db))
    assert list(out.beats) == ["AAPL"] and len(out.beats["AAPL"]) == 4


def test_a_day_outside_the_window_or_a_bad_ticker_is_refused() -> None:
    db = FakeDb({"events": []})
    with pytest.raises(HTTPException) as old:
        run(route.stock_day("NVDA", day=date.today() - timedelta(days=200), user={}, db=db))
    assert old.value.status_code == 422
    with pytest.raises(HTTPException) as bad:
        run(route.stock_day("not a ticker!", day=date.today(), user={}, db=db))
    assert bad.value.status_code == 422
    assert run(route.stock_day("nvda", day=date.today(), user={}, db=db)).records == []
