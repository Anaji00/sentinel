"""A futures symbol holds the contract's price or nothing.

On 26 Dec 2026 the newest stored Brent price was 58.82, which is the fund BNO; Brent was near 90. October's repair had moved such rows away and
left the fund as the fallback for a closed market or a failed request, so they came back every evening.
"""
from __future__ import annotations

import asyncio
import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from shared.utils.futures_prices import FUND_OF, is_fund_price, on_the_minute, stored_price_kind

ROOT = Path(__file__).resolve().parents[1]
TUESDAY = datetime(2026, 12, 22, 15, 30, tzinfo=timezone.utc)


def _load(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _candle(ticker: str, proxy_symbol, is_proxy: bool, open_p: float, close: float):
    from services.enrichment.enrichers.tradfi import TradFiEnricher

    e = TradFiEnricher.__new__(TradFiEnricher)
    e.redis_client = SimpleNamespace(raw=SimpleNamespace(set=AsyncMock(return_value=True)))
    e.db = SimpleNamespace(execute=AsyncMock())
    e.scorer = SimpleNamespace(check_watchlist=AsyncMock(return_value=False))
    raw = SimpleNamespace(source="finnhub_equities", event_id="e", trace_id="t", occurred_at=TUESDAY, raw_payload={
        "ticker": ticker, "trade_type": "OHLCV_MINUTE_BAR", "open": open_p, "high": max(open_p, close), "low": min(open_p, close), "close": close,
        "volume": None, "proxy_symbol": proxy_symbol, "is_proxy": is_proxy})
    return asyncio.run(e._enrich_equity_candle(raw, raw.raw_payload)), e


@pytest.mark.parametrize("ticker", sorted(FUND_OF))
def test_a_funds_price_is_not_stored_cached_or_reported_as_the_future(ticker: str) -> None:
    event, e = _candle(ticker, FUND_OF[ticker], True, 55.0, 58.82)          # +6.9%, which would be an event
    assert event is None
    e.db.execute.assert_not_awaited()
    e.redis_client.raw.set.assert_not_awaited()


def test_the_contracts_own_price_and_a_funds_own_price_still_are() -> None:
    event, e = _candle("BZ=F", "BZ=F", False, 88.0, 91.0)
    assert event is not None and "(BZ=F)" in event.headline
    e.db.execute.assert_awaited_once()
    _, e = _candle("XLE", "XLE", False, 90.0, 90.5)
    e.db.execute.assert_awaited_once()


def test_the_name_quoted_decides_even_without_the_flag() -> None:
    assert is_fund_price({"ticker": "BZ=F", "proxy_symbol": "BNO"})
    assert is_fund_price({"ticker": "bz=f", "is_proxy": True})
    assert not is_fund_price({"ticker": "BZ=F"})
    assert not is_fund_price({"ticker": "BZ=F", "proxy_symbol": "BZ=F", "is_proxy": False})
    assert not is_fund_price({"ticker": "BNO", "proxy_symbol": "BNO"})


def test_an_old_row_is_the_funds_only_when_clearly_so() -> None:
    fetched = TUESDAY + timedelta(seconds=17, microseconds=250)
    assert on_the_minute(TUESDAY) and not on_the_minute(fetched)
    assert stored_price_kind(fetched, 58.82, 58.7, 90.1) == "fund"
    assert stored_price_kind(fetched, 90.3, 58.7, 90.1) == "contract"       # the last-resort quote was the contract's own
    assert stored_price_kind(TUESDAY, 58.82, 58.7, 90.1) == "contract"      # a minute bar never came from a fund
    # Silver and its fund are 8% apart.
    assert stored_price_kind(fetched, 60.1, 60.0, 65.2) == "fund"
    assert stored_price_kind(fetched, 65.0, 60.0, 65.2) == "contract"
    assert stored_price_kind(fetched, 62.6, 60.0, 65.2) == "unclear"
    # With no price of the fund's own, only a row the contract cannot explain.
    assert stored_price_kind(fetched, 58.82, None, 90.1) == "fund"
    assert stored_price_kind(fetched, 80.0, None, 90.1) == "unclear"
    assert stored_price_kind(fetched, 60.1, None, 65.2) == "unclear"
    assert stored_price_kind(fetched, 58.82, None, None) == "unclear"
    assert stored_price_kind(fetched, 58.82, 58.7, None) == "unclear"


# -- the collector ---------------------------------------------------------------------------------------------------------------------
def _cycle(monkeypatch, yahoo: dict, real: bool = True):
    macro = _load("macro_futures", "services/collector-macro/main.py")
    asked: list[str] = []
    fund = {"close": 58.82, "open": 58.8, "high": 58.9, "low": 58.7, "volume": 10.0, "provider": "test", "is_proxy": False}

    async def alpaca(tickers):
        return {t: {**fund, "proxy_symbol": macro.FALLBACK_MAP[t]} for t in tickers if t in macro.FALLBACK_MAP}

    async def other(*args):
        asked.append(args[-1])
        return dict(fund)

    async def none(*_a):
        return None

    async def contract(_session, _ticker):
        return dict(yahoo)

    for name, fn in (("fetch_alpaca_quotes", alpaca), ("fetch_finnhub_quote", other), ("fetch_yfinance_single", other),
                     ("fetch_live_sofr_rate", none), ("fetch_yahoo_future", contract)):
        monkeypatch.setattr(macro, name, fn)
    monkeypatch.setattr(macro, "REAL_FUTURES", real)
    producer, cache = SimpleNamespace(send=AsyncMock()), SimpleNamespace(raw=SimpleNamespace(set=AsyncMock()))
    asyncio.run(macro.fetch_and_publish(producer, cache))
    sent = {c.args[1]["raw_payload"]["ticker"]: c.args[1]["raw_payload"] for c in producer.send.await_args_list}
    return sent, {c.args[0].rsplit(":", 1)[-1] for c in cache.raw.set.await_args_list}, asked


@pytest.mark.parametrize("real", [True, False])
def test_without_a_contract_bar_a_future_is_neither_sent_nor_cached(monkeypatch, real: bool) -> None:
    sent, cached, asked = _cycle(monkeypatch, {}, real)
    assert "TLT" in sent and "TLT" in cached                 # the funds go on
    assert not [t for t in (*sent, *cached, *asked) if t.endswith("=F")]


def test_with_a_contract_bar_every_future_is_sent_as_itself(monkeypatch) -> None:
    bar = {"close": 90.1, "open": 90.0, "high": 90.2, "low": 89.9, "volume": 5.0, "bar_time": int(TUESDAY.timestamp()), "is_proxy": False,
           "provider": "Yahoo"}
    sent, cached, _ = _cycle(monkeypatch, bar)
    assert {t for t in sent if t.endswith("=F")} == set(FUND_OF) == {t for t in cached if t.endswith("=F")}
    assert not any(is_fund_price(p) for p in sent.values())


def test_no_future_is_mapped_to_another_symbol() -> None:
    macro = _load("macro_futures_map", "services/collector-macro/main.py")
    assert all(asked_for == t and not t.endswith("=F") for t, asked_for in macro.FALLBACK_MAP.items())


# -- the script that marks the old rows ------------------------------------------------------------------------------------------------
class _Conn:
    """Stands in for asyncpg: answers the script's reads and records its writes."""

    def __init__(self, marked: int = 1) -> None:
        t = TUESDAY + timedelta(seconds=9)
        self.rows = [{"ticker": "BZ=F", "time": t, "close": 58.82, "source": "finnhub_equities"},
                     {"ticker": "BZ=F", "time": t + timedelta(minutes=1), "close": 90.2, "source": "finnhub_equities"}]
        self.wrote: list[str] = []
        self.readonly = None
        self.marked = marked
        self.no_fund_minutes = False
        self.daily: dict[str, list] = {}

    def transaction(self, readonly: bool = False):
        self.readonly = readonly
        return _Nothing()

    async def fetch(self, sql, tickers, *_a, timeout=None):
        if "<> time" in sql:
            return self.rows
        if "daily_bars" in sql:
            return self.daily.get("contract" if "macro_daily_bars" in sql else "fund", [])
        if self.no_fund_minutes and "BNO" in tickers:
            return []
        return [{"ticker": "BNO" if "BNO" in tickers else "BZ=F", "hour": TUESDAY.replace(minute=0), "close": 58.7 if "BNO" in tickers else 90.1}]

    async def fetchval(self, _sql, *_a):
        return False

    async def execute(self, sql, *_a, timeout=None):
        self.wrote.append(sql)
        return f"UPDATE {self.marked}"

    async def executemany(self, sql, rows, timeout=None):
        self.wrote.append(sql)
        self.saved = rows


class _Nothing:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_a):
        return False


def test_the_script_changes_nothing_by_default_and_refuses_a_wrong_count() -> None:
    script = _load("mark_fund_priced_futures", "scripts/mark_fund_priced_futures.py")
    conn = _Conn()
    assert asyncio.run(script.run(conn, script.parse([]))) == 0
    assert conn.wrote == [] and conn.readonly is True
    assert asyncio.run(script.run(conn, script.parse(["--apply", "--rows", "2"]))) == 1
    assert conn.wrote == []
    with pytest.raises(SystemExit):
        script.parse(["--apply"])


def test_a_row_is_found_when_the_funds_minute_bars_have_stopped(capsys) -> None:
    """BNO's stopped on 3 December, so the first dry run called Brent's 58.82 of 24 December unclear."""
    script = _load("mark_fund_priced_futures", "scripts/mark_fund_priced_futures.py")
    conn = _Conn()
    conn.no_fund_minutes = True
    conn.daily = {"fund": [{"ticker": "BNO", "hour": TUESDAY - timedelta(hours=18), "close": 58.4}]}
    found = asyncio.run(script.find(conn, TUESDAY + timedelta(days=1)))
    assert [f[2] for f in found] == [58.82] and "0 of the fund's judged by distance" in capsys.readouterr().out
    conn.daily = {}
    found = asyncio.run(script.find(conn, TUESDAY + timedelta(days=1)))
    assert [f[2] for f in found] == [58.82] and "1 of the fund's judged by distance" in capsys.readouterr().out


def test_the_script_saves_the_old_source_then_marks_only_the_funds_row() -> None:
    script = _load("mark_fund_priced_futures", "scripts/mark_fund_priced_futures.py")
    conn = _Conn()
    assert asyncio.run(script.run(conn, script.parse(["--apply", "--rows", "1"]))) == 0
    assert [(r[0], r[2], r[3], r[4]) for r in conn.saved] == [("BZ=F", 58.82, "BNO", "finnhub_equities")]
    assert conn.wrote.index(script.SAVE) < conn.wrote.index(script.MARK_ROWS)
    assert not any("DELETE" in sql.upper() for sql in conn.wrote)
    with pytest.raises(RuntimeError):
        asyncio.run(script.run(_Conn(marked=0), script.parse(["--apply", "--rows", "1"])))
