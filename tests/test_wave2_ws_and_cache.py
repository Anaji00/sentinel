"""Tests for Wave 2 API caching (/events/{domain}, /radar/market-series) and WS live-feed fixes."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from services.api_gateway.routes import events as events_route
from services.api_gateway.routes import radar as radar_route


class _FakeRawRedis:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str):
        return self.store.get(key)

    async def set(self, key: str, val: str, ex=None, nx: bool = False):
        if nx and key in self.store:
            return False
        self.store[key] = val
        return True

    async def delete(self, key: str):
        self.store.pop(key, None)


@pytest.mark.asyncio
async def test_ws_live_feed_closes_cleanly_when_redis_is_none() -> None:
    ws = MagicMock()
    ws.app = SimpleNamespace(state=SimpleNamespace(redis=None, db=None))
    ws.state = SimpleNamespace(user_id="u-null-redis")
    ws.client = SimpleNamespace(host="127.0.0.1")
    ws.accept = AsyncMock()
    ws.close = AsyncMock()

    with patch.object(events_route, "verify_websocket_api_key", new=AsyncMock(return_value=True)):
        await events_route.websocket_live_feed(ws, min_anomaly=0.0)

    ws.accept.assert_not_awaited()
    ws.close.assert_awaited_once()
    assert ws.close.call_args.kwargs.get("code") == 1013


@pytest.mark.asyncio
async def test_ws_live_feed_filters_opening_backlog_by_min_anomaly() -> None:
    ws = MagicMock()
    ws.app = SimpleNamespace(
        state=SimpleNamespace(
            db=SimpleNamespace(
                query=AsyncMock(
                    return_value=[
                        {
                            "event_id": "zero-1",
                            "type": "equity_block",
                            "occurred_at": datetime(2026, 12, 28, 11, 59, tzinfo=timezone.utc),
                            "primary_entity_id": "ZZZ",
                            "primary_entity_name": "ZZZ",
                            "region": "US",
                            "anomaly_score": 0.0,
                            "source": "finnhub",
                            "headline": "zero",
                        },
                        {
                            "event_id": "low-1",
                            "type": "equity_block",
                            "occurred_at": datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc),
                            "primary_entity_id": "AAA",
                            "primary_entity_name": "AAA",
                            "region": "US",
                            "anomaly_score": 0.25,
                            "source": "finnhub",
                            "headline": "low",
                        },
                        {
                            "event_id": "high-1",
                            "type": "equity_block",
                            "occurred_at": datetime(2026, 12, 28, 12, 1, tzinfo=timezone.utc),
                            "primary_entity_id": "BBB",
                            "primary_entity_name": "BBB",
                            "region": "US",
                            "anomaly_score": 0.91,
                            "source": "finnhub",
                            "headline": "high",
                        },
                    ]
                )
            )
        )
    )
    ws.send_json = AsyncMock()
    ws.receive = AsyncMock(return_value={"type": "websocket.disconnect"})

    q: asyncio.Queue = asyncio.Queue()
    with patch("services.api_gateway.routes.events.asyncio.sleep", new=AsyncMock()):
        await events_route._send_live_feed(ws, min_anomaly=0.4, queue=q)

    sent = [c.args[0] for c in ws.send_json.call_args_list]
    assert [e["event_id"] for e in sent] == ["high-1"]


@pytest.mark.asyncio
async def test_ws_live_feed_enforces_per_user_socket_cap() -> None:
    ws = MagicMock()
    ws.state = SimpleNamespace(user_id="u-capped")
    ws.client = SimpleNamespace(host="127.0.0.1")
    ws.close = AsyncMock()

    events_route._open_live_sockets_by_user["u-capped"] = events_route.MAX_LIVE_SOCKETS_PER_USER
    try:
        with patch.object(events_route, "verify_websocket_api_key", new=AsyncMock(return_value=True)):
            await events_route.websocket_live_feed(ws, min_anomaly=0.0)
    finally:
        events_route._open_live_sockets_by_user.pop("u-capped", None)

    ws.close.assert_awaited_once()
    assert ws.close.call_args.kwargs.get("code") == 1013


@pytest.mark.asyncio
async def test_events_domain_and_market_series_use_short_redis_cache() -> None:
    raw = _FakeRawRedis()
    redis_wrap = SimpleNamespace(raw=raw)

    db = SimpleNamespace(
        query=AsyncMock(
            return_value=[
                {
                    "event_id": "e-1",
                    "type": "equity_block",
                    "occurred_at": datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc),
                    "primary_entity_id": "NVDA",
                    "primary_entity_name": "NVDA",
                    "entity_name": "NVDA",
                    "region": "US",
                    "anomaly_score": 0.85,
                    "source": "finnhub",
                    "tags": [],
                    "domain": "tradfi",
                    "latitude": None,
                    "longitude": None,
                    "headline": "NVDA block",
                    "summary": "NVDA block",
                    "domain_data": {"ticker": "NVDA"},
                }
            ]
        )
    )

    first = await events_route.get_domain_events(
        "tradfi", limit=20, region_spread=0, min_anomaly=0.0, start_time=None, end_time=None, types=None, db=db, redis=redis_wrap
    )
    second = await events_route.get_domain_events(
        "tradfi", limit=20, region_spread=0, min_anomaly=0.0, start_time=None, end_time=None, types=None, db=db, redis=redis_wrap
    )
    assert len(first) == 1 and len(second) == 1
    assert second[0]["event_id"] == first[0]["event_id"]
    assert second[0]["financial_data"] == {"ticker": "NVDA"}
    assert second[0]["occurred_at"] == first[0]["occurred_at"].isoformat()
    assert db.query.await_count == 1  # second call served from Redis cache

    # /radar/market-series caches repeated polls too
    ms_db = SimpleNamespace(
        query=AsyncMock(
            return_value=[
                {
                    "primary_entity_id": "SPY",
                    "primary_entity_name": "SPY",
                    "occurred_at": datetime(2026, 12, 28, 12, i, tzinfo=timezone.utc),
                    "anomaly_score": 0.1,
                    "financial_data": {"close": 500.0 + i},
                    "crypto_data": {},
                }
                for i in range(6)
            ]
        )
    )
    r1 = await radar_route.get_market_series(symbols="SPY", limit=20, db=ms_db, redis=redis_wrap)
    r2 = await radar_route.get_market_series(symbols="SPY", limit=20, db=ms_db, redis=redis_wrap)
    assert r1 == r2 and len(r1["series"]["SPY"]) == 6
    assert ms_db.query.await_count == 1
