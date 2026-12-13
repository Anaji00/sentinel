"""GET /api/v1/stocks/{ticker}/records: stored earnings results and the newest option reading, read only and honest about gaps."""

from __future__ import annotations

import asyncio
from datetime import date
from typing import Any, List

import pytest
from fastapi import HTTPException

from services.api_gateway.routes import stock_events as route


class FakeDb:
    def __init__(self, earnings: List[dict], options: List[dict], broken: str = "") -> None:
        self.rows = {"earnings_surprises": earnings, "option_daily": options}
        self.broken = broken

    async def query(self, sql: str, *args: Any) -> List[dict]:
        table = next(t for t in self.rows if t in sql)
        if table == self.broken:
            raise RuntimeError("down")
        return self.rows[table]


def read(db: Any, ticker: str = "nvda") -> route.StockRecords:
    return asyncio.run(route.stock_records(ticker, user={}, db=db))


def test_a_missing_figure_stays_missing() -> None:
    out = read(FakeDb([{"period": date(2026, 9, 30), "eps_actual": 2.22, "eps_estimate": None, "surprise_pct": float("nan")}],
                      [{"day": date(2026, 12, 11), "call_volume": 10, "put_volume": None, "put_call_ratio": None, "atm_iv": 0.5}]))
    assert out.ticker == "NVDA" and out.unavailable == []
    assert (out.earnings[0].eps_actual, out.earnings[0].eps_estimate, out.earnings[0].surprise_pct) == (2.22, None, None)
    assert out.options is not None and out.options.day == date(2026, 12, 11)
    assert (out.options.call_volume, out.options.put_volume, out.options.put_call_ratio, out.options.atm_iv) == (10.0, None, None, 0.5)


def test_nothing_stored_is_empty_and_a_failed_read_is_named() -> None:
    empty = read(FakeDb([], []))
    assert empty.earnings == [] and empty.options is None and empty.unavailable == []
    failed = read(FakeDb([], [], broken="option_daily"))
    assert failed.options is None and failed.unavailable == ["options"]


def test_the_options_block_reads_the_table_that_is_still_written() -> None:
    # 12 Dec 2026: option_chain_daily stopped on 19 Nov when its Cboe collector was retired.
    assert "FROM option_daily" in route._OPTIONS_SQL and "option_chain_daily" not in route._OPTIONS_SQL


def test_bad_requests_are_refused() -> None:
    with pytest.raises(HTTPException) as bad:
        read(FakeDb([], []), "not a ticker!")
    assert bad.value.status_code == 422
    with pytest.raises(HTTPException) as down:
        read(None)
    assert down.value.status_code == 503
