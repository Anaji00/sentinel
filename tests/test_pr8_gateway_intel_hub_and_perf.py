"""Unit tests for PR-8: Gateway Intel Hub correctness & query performance."""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest
from pydantic import ValidationError

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.api_gateway.routes import (
    alerts,
    cases,
    intel_hub,
    portfolio,
    predictions,
    public_data,
    radar,
    signals,
    stock_thesis,
)
from shared.utils.market_cap import cached_market_caps, market_cap_key
from shared.utils.stock_signals import summarize_13f_crowding


class _CacheRawRedis:
    """In-memory async Redis double with get/set/delete/mget/zrevrange/zrange/scan/hget/hgetall."""

    def __init__(self, initial: Optional[Dict[str, Any]] = None) -> None:
        self.store: Dict[str, Any] = dict(initial or {})
        self.mget_calls: List[List[str]] = []
        self.get_calls: List[str] = []
        self.set_calls: List[str] = []
        self.zsets: Dict[str, List[tuple[Any, float]]] = {}
        self.hashes: Dict[str, Dict[str, Any]] = {}

    async def get(self, key: str) -> Any:
        self.get_calls.append(key)
        return self.store.get(key)

    async def set(self, key: str, value: Any, ex: Optional[int] = None, nx: bool = False) -> bool:
        self.set_calls.append(key)
        if nx and key in self.store:
            return False
        self.store[key] = value
        return True

    async def delete(self, key: str) -> int:
        return 1 if self.store.pop(key, None) is not None else 0

    async def mget(self, keys: List[str]) -> List[Any]:
        self.mget_calls.append(list(keys))
        return [self.store.get(k) for k in keys]

    async def zrevrange(self, key: str, start: int, end: int, withscores: bool = False) -> List[Any]:
        items = list(reversed(sorted(self.zsets.get(key, []), key=lambda kv: kv[1])))
        sliced = items[start : end + 1]
        return sliced if withscores else [m for m, _ in sliced]

    async def zrange(self, key: str, start: int, end: int, withscores: bool = False) -> List[Any]:
        items = sorted(self.zsets.get(key, []), key=lambda kv: kv[1])
        sliced = items[start : end + 1]
        return sliced if withscores else [m for m, _ in sliced]

    async def hget(self, key: str, field: str) -> Any:
        return self.hashes.get(key, {}).get(field)

    async def hgetall(self, key: str) -> Dict[str, Any]:
        return dict(self.hashes.get(key, {}))

    async def scan(self, cursor: int = 0, match: str = "*", count: int = 100) -> tuple[int, List[str]]:
        return (0, [])


class _RedisWrap:
    def __init__(self, raw: Any) -> None:
        self.raw = raw


class _NoSetRawRedis:
    """Fake Redis lacking .set(), mirroring chaos-test doubles."""

    def __init__(self, initial: Optional[Dict[str, Any]] = None) -> None:
        self.store = dict(initial or {})
        self.get_calls: List[str] = []

    async def get(self, key: str) -> Any:
        self.get_calls.append(key)
        return self.store.get(key)

    async def hgetall(self, key: str) -> Dict[str, Any]:
        return {}


def test_13f_crowding_is_unknown_from_a_total_and_measured_from_positions() -> None:
    # Until 23 Dec 2026 a total was scored as equal positions: 420 holders gave a crowding score near 0.6 of 100 whatever each one held.
    agg = summarize_13f_crowding("NVDA", latest={"holders": 420, "shares": 1e6, "filers": 8000})
    assert agg["filer_count"] == 420
    assert agg["hhi"] is None and agg["top5_share_pct"] is None and agg["days_to_exit"] is None
    assert agg["regime"] == "unknown"

    exact = summarize_13f_crowding("NVDA", latest={"holders": 2, "shares": 200.0, "filers": 8000, "top5_share": 1.0, "hhi": 5000.0})
    assert exact["filer_count"] == 2
    assert exact["hhi"] == 5000.0
    assert exact["top5_share_pct"] == 100.0


def test_get_catalysts_orders_option_surface_by_day_desc() -> None:
    seen_sql: List[str] = []

    class _Db:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            seen_sql.append(sql)
            return []

    asyncio.run(intel_hub.get_catalyst_calendar(db=_Db(), redis=_RedisWrap(_CacheRawRedis()), _user={}))
    opt_sql = [s for s in seen_sql if "option_surface_indicative" in s]
    assert len(opt_sql) == 1
    assert "ORDER BY ticker, day DESC" in opt_sql[0]
    assert "as_of" not in opt_sql[0]


def test_get_stock_signals_concurrent_dockets_and_cache() -> None:
    today = date.today()
    dockets = [
        {
            "docket_id": "d1",
            "case_name": "SEC v. ACME Corp",
            "nature_of_suit": "850 Securities",
            "date_filed": (today - timedelta(days=15)).isoformat(),
            "is_enforcement": True,
            "materiality_score": 0.9,
        },
        {
            "docket_id": "d2",
            "case_name": "Contract Dispute",
            "nature_of_suit": "190 Contract",
            "date_filed": (today - timedelta(days=180)).isoformat(),
            "is_enforcement": False,
            "materiality_score": 0.2,
        },
        {
            "docket_id": "d3",
            "case_name": "Old Case",
            "nature_of_suit": "190 Contract",
            "date_filed": (today - timedelta(days=400)).isoformat(),
            "is_enforcement": False,
            "materiality_score": 0.1,
        },
    ]

    in_flight = 0
    max_in_flight = 0
    query_calls: List[str] = []

    class _Db:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            nonlocal in_flight, max_in_flight
            query_calls.append(sql)
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            try:
                await asyncio.sleep(0.01)
                if "corporate_court_dockets" in sql:
                    return list(dockets)
                if "inst_holdings_13f" in sql:
                    return [{"period": "2026-09-30", "holders": 420, "shares": 5_000_000, "filers": 420}]
                return []
            finally:
                in_flight -= 1

    raw = _CacheRawRedis()
    redis = _RedisWrap(raw)
    res1 = asyncio.run(intel_hub.get_stock_signals("acme", db=_Db(), redis=redis, _user={}))
    assert max_in_flight > 5
    docket_sql = [s for s in query_calls if "corporate_court_dockets" in s]
    assert len(docket_sql) == 1
    assert "case_name" in docket_sql[0] and "date_filed" in docket_sql[0] and "nos_code" in docket_sql[0]
    assert res1["crowding_13f"]["regime"] == "unknown" and res1["crowding_13f"]["filer_count"] == 420
    gv = res1["governance_velocity"]
    assert gv["recent_90d_cases"] == 1
    assert gv["enforcement_cases"] == 1

    calls_after_first = len(query_calls)
    res2 = asyncio.run(intel_hub.get_stock_signals("ACME", db=_Db(), redis=redis, _user={}))
    assert res2 == res1
    assert len(query_calls) == calls_after_first
    assert any("intel_hub_stock_signals" in k for k in raw.set_calls)

    # Chaos-test compatibility: fake Redis without .set() runs uncached.
    res3 = asyncio.run(intel_hub.get_stock_signals("ACME", db=_Db(), redis=_RedisWrap(_NoSetRawRedis()), _user={}))
    assert res3["ticker"] == "ACME"
    assert len(query_calls) > calls_after_first


def test_get_portfolio_radar_concurrent_and_isolates_ticker_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    in_flight = 0
    max_in_flight = 0

    async def _fake_sit(*, db: Any, redis: Any, _user: Any) -> Dict[str, Any]:
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            await asyncio.sleep(0.02)
            return {"playbooks": {"active_count": 0, "playbooks": []}, "macro_regime": {"regime": "neutral"}}
        finally:
            in_flight -= 1

    async def _fake_sig(ticker: str, *, db: Any, redis: Any, _user: Any) -> Dict[str, Any]:
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        try:
            await asyncio.sleep(0.02)
            if ticker == "BAD":
                raise RuntimeError("boom")
            return {"ticker": ticker, "conviction": {"score": 55, "stance": "neutral"}}
        finally:
            in_flight -= 1

    monkeypatch.setattr(intel_hub, "get_situation_room", _fake_sit)
    monkeypatch.setattr(intel_hub, "get_stock_signals", _fake_sig)

    report = asyncio.run(
        intel_hub.get_portfolio_radar(tickers="NVDA,BAD,XOM", db=None, redis=_RedisWrap(_CacheRawRedis()), _user={})
    )
    assert max_in_flight == 4
    assert isinstance(report, dict)
    assert "opportunity_buckets" in report


def test_events_queries_bound_occurred_at_and_freshness_is_cached() -> None:
    event_queries = [(k, sql) for k, (sql, _) in signals._FRESHNESS_SQL.items() if "FROM events" in sql]
    assert len(event_queries) == 4
    for name, sql in event_queries:
        assert "occurred_at > NOW() - INTERVAL '8 days'" in sql, f"{name} missing occurred_at bound"
    assert "occurred_at > NOW() - INTERVAL '8 days'" in stock_thesis._EVENTS_SQL

    calls = 0

    class _Db:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            nonlocal calls
            calls += 1
            return [{"v": datetime.now(timezone.utc)}]

    raw = _CacheRawRedis()
    out1 = asyncio.run(signals.data_freshness(db=_Db(), redis_client=_RedisWrap(raw), user={}))
    first_calls = calls
    assert first_calls == len(signals._FRESHNESS_SQL)
    out2 = asyncio.run(signals.data_freshness(db=_Db(), redis_client=_RedisWrap(raw), user={}))
    assert out2 == out1
    assert calls == first_calls
    assert any("signals_freshness" in k for k in raw.set_calls)


def test_cached_market_caps_and_radar_batch_mget_and_iv_case() -> None:
    raw = _CacheRawRedis({
        market_cap_key("NVDA"): "3000000000000",
        market_cap_key("TINY"): "50000000",
        "sentinel:refdata:NVDA": json.dumps({"sector": "Technology"}),
        "sentinel:refdata:BAD": "{not-json",
        "sentinel:options:iv:AAPL": "0.35",
    })
    raw.zsets[radar.MOVERS_DAY_ZSET] = [(b"NVDA", 5.0), (b"TINY", 12.0)]
    redis = _RedisWrap(raw)

    caps = asyncio.run(cached_market_caps(redis, ["nvda", "TINY", "NVDA"]))
    assert caps == {"NVDA": 3e12, "TINY": 5e7}
    assert len(raw.mget_calls) == 1

    # Fallback when mget is unavailable.
    fb_caps = asyncio.run(cached_market_caps(_RedisWrap(_NoSetRawRedis({market_cap_key("NVDA"): "2000000000000"})), ["NVDA"]))
    assert fb_caps == {"NVDA": 2e12}

    # Gated movers uses mget and skips per-ticker cap get.
    raw.mget_calls.clear()
    raw.get_calls.clear()
    res = asyncio.run(radar.get_movers(direction="gainers", limit=5, window_hours=24, min_market_cap_usd=10_000_000_000.0, redis=redis, db=None))
    assert [m["ticker"] for m in res["movers"]] == ["NVDA"]
    assert res["movers"][0]["market_cap_usd"] == 3e12
    assert any(market_cap_key("NVDA") in c for c in raw.mget_calls)
    assert not any(k.startswith("sentinel:marketcap:usd:") for k in raw.get_calls)

    # _attach_sectors batches via mget and isolates malformed JSON.
    raw.mget_calls.clear()
    movers = [{"ticker": "NVDA"}, {"ticker": "BAD"}, {"ticker": "MISS"}]
    conc = asyncio.run(radar._attach_sectors(redis, movers, ["NVDA", "BAD", "MISS"]))
    assert [m["sector"] for m in movers] == ["Technology", "UNKNOWN", "UNKNOWN"]
    assert conc == {"UNKNOWN": 2, "Technology": 1}
    assert len(raw.mget_calls) == 1

    # Covered call uppercases options IV Redis key.
    raw.get_calls.clear()
    asyncio.run(
        radar.get_covered_call_recommendations(
            ticker="aapl",
            z_score=3.0,
            current_price=200.0,
            target_delta=0.30,
            dte_days=30,
            db=None,
            redis=redis,
        )
    )
    assert "sentinel:options:iv:AAPL" in raw.get_calls
    assert "sentinel:options:iv:aapl" not in raw.get_calls


def test_alerts_evaluate_batches_with_single_unnest_query() -> None:
    now = datetime.now(timezone.utc)
    seen_queries: List[tuple[str, tuple[Any, ...]]] = []
    executed: List[tuple[str, tuple[Any, ...]]] = []

    class _Db:
        def __init__(self, fail_batch: bool = False) -> None:
            self.fail_batch = fail_batch

        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            seen_queries.append((sql, args))
            if "FROM price_alerts" in sql:
                return [
                    {"id": 1, "ticker": "NVDA", "direction": "above", "level": 100.0, "created_at": now - timedelta(hours=1), "checked_at": now - timedelta(minutes=30)},
                    {"id": 2, "ticker": "AAPL", "direction": "below", "level": 150.0, "created_at": now - timedelta(hours=1), "checked_at": now - timedelta(minutes=30)},
                ]
            if self.fail_batch:
                raise RuntimeError("db down")
            return [
                {"id": 1, "high": 105.0, "low": 99.0, "at": now},
                {"id": 2, "high": 160.0, "low": 155.0, "at": now},
            ]

        async def execute(self, sql: str, *args: Any) -> None:
            executed.append((sql, args))

    asyncio.run(alerts._evaluate(_Db(), "alice"))
    unnest_queries = [(s, a) for s, a in seen_queries if "UNNEST" in s]
    assert len(unnest_queries) == 1
    assert unnest_queries[0][1][0] == [1, 2]
    assert any("triggered_at = NOW()" in s and a[0] == 1 for s, a in executed)
    assert any("id = ANY($1::bigint[])" in s and a[0] == [2] for s, a in executed)

    # Batch failure leaves checked_at untouched.
    seen_queries.clear()
    executed.clear()
    asyncio.run(alerts._evaluate(_Db(fail_batch=True), "alice"))
    assert executed == []


def test_cases_bounds_and_mget_batching() -> None:
    with pytest.raises(ValidationError):
        cases.CreateCaseRequest(title="Valid Title", description="x" * 10001)
    with pytest.raises(ValidationError):
        cases.CreateCaseRequest(title="Valid Title", description="ok", tags=["t"] * 101)
    with pytest.raises(ValidationError):
        cases.UpdateCaseRequest(title="ab")
    with pytest.raises(ValidationError):
        cases.AddCaseNoteRequest(content="n" * 10001)

    raw = _CacheRawRedis({
        f"{cases.REDIS_CASES_PREFIX}c1": json.dumps({"case_id": "c1", "status": "open", "priority": "high"}),
        f"{cases.REDIS_CASES_PREFIX}c2": json.dumps({"case_id": "c2", "status": "closed", "priority": "low"}),
    })
    raw.zsets[cases.REDIS_CASES_INDEX] = [("c1", 2.0), ("c2", 1.0)]
    out = asyncio.run(cases.list_cases(status=None, priority=None, limit=10, redis=_RedisWrap(raw)))
    assert out["count"] == 2
    assert len(raw.mget_calls) == 1
    assert raw.get_calls == []


def test_public_data_and_predictions_response_caching() -> None:
    calls = 0

    class _Db:
        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            nonlocal calls
            calls += 1
            return []

    raw = _CacheRawRedis()
    redis = _RedisWrap(raw)
    db = _Db()

    asyncio.run(public_data.get_public_data_overview(db=db, redis=redis, _user={}))
    c1 = calls
    asyncio.run(public_data.get_public_data_overview(db=db, redis=redis, _user={}))
    assert calls == c1
    assert any("public_data_overview" in k for k in raw.set_calls)

    asyncio.run(public_data.get_ticker_public_data("nvda", limit=5, db=db, redis=redis, _user={}))
    c2 = calls
    asyncio.run(public_data.get_ticker_public_data("NVDA", limit=5, db=db, redis=redis, _user={}))
    assert calls == c2
    assert any("public_data_ticker" in k for k in raw.set_calls)

    # Direct call omitting redis (matching existing tests) still works.
    direct = asyncio.run(public_data.get_public_data_overview(db=db, _user=None))
    assert "counts" in direct

    # Predictions /stocks and /track-record cache when Redis supports get/set.
    asyncio.run(predictions.stock_predictions(days=30, redis_client=redis, db=db, user={}))
    c3 = calls
    asyncio.run(predictions.stock_predictions(days=30, redis_client=redis, db=db, user={}))
    assert calls == c3
    assert any("predictions_stocks" in k for k in raw.set_calls)

    asyncio.run(predictions.track_record(db=db, redis_client=redis, user={}))
    c4 = calls
    asyncio.run(predictions.track_record(db=db, redis_client=redis, user={}))
    assert calls == c4
    assert any("predictions_track_record" in k for k in raw.set_calls)


def test_portfolio_summary_reads_the_traders_paper_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """Changed 26 Dec 2026. This held the opposite (the default broker), which on NAJITOP is the gateway's own order simulator: a fixed
    $100,000 set against the auto-trader's stored equity, a loss that never happened. "alpaca" is always the paper venue."""
    seen: List[tuple[tuple[Any, ...], Dict[str, Any]]] = []

    class _Acct:
        def model_dump(self) -> Dict[str, Any]:
            return {"equity": 100000.0, "cash": 50000.0}

    class _Broker:
        async def get_account(self) -> _Acct:
            return _Acct()

    def _fake_get_broker(*args: Any, **kwargs: Any) -> _Broker:
        seen.append((args, kwargs))
        return _Broker()

    monkeypatch.setattr(portfolio, "get_broker", _fake_get_broker)
    out = asyncio.run(portfolio.get_portfolio_summary(redis=None, db=None))
    assert isinstance(out, dict)
    assert len(seen) == 1
    assert seen[0][0] == ("alpaca",)
    assert "redis_client" in seen[0][1]
