"""
tests/test_api_gateway.py

Consolidated Test Suite: API Gateway Metrics, Route Helpers, Market Series & Raw/Normalized Event Models.
Combines:
  - test_api_gateway_metrics.py
  - test_entity_normalization_and_routes.py
  - test_market_series_route.py
  - test_events.py
"""

import asyncio
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock
from pydantic import ValidationError
from fastapi.testclient import TestClient

from services.api_gateway.routes.main import app
from services.api_gateway.helpers import get_clean_entity_label
from services.api_gateway.routes.radar import get_market_series
from shared.models.events import RawEvent, NormalizedEvent, EventType, Entity, EntityType, CorrelationCluster, AlertTier, FinancialData, RawIngestEnvelope, compute_payload_hash
from shared.utils.equities import parse_occ_option_symbol


# ── 1. API GATEWAY METRICS & AUTH TEST ───────────────────────────────────────

def test_api_gateway_metrics_endpoints_require_a_credential(monkeypatch):
    """Metrics are operational intelligence, not a public page.

    This test used to assert the opposite -- that /metrics and /metrics/json
    returned 200 with no credential -- and so pinned the exposure in place.
    Those endpoints publish per-service throughput, queue depth, error counts,
    model latency and the platform's own detection rates: a live map of what is
    running, what is failing and what is being noticed.

    A scrape token keeps Prometheus working, because a scraper cannot present a
    session cookie. With no METRICS_TOKEN configured the endpoints fall through
    to the ordinary API-key check rather than opening up.
    """
    import services.api_gateway.dependencies as deps

    monkeypatch.setattr(deps, "METRICS_TOKEN", "scrape-secret")
    client = TestClient(app)

    # No token and no session: refused by the ordinary credential check.
    assert client.get("/metrics").status_code in (401, 403)
    assert client.get("/metrics/json").status_code in (401, 403)

    ok = client.get("/metrics", headers={"X-Metrics-Token": "scrape-secret"})
    assert ok.status_code == 200

    ok_json = client.get("/metrics/json", headers={"X-Metrics-Token": "scrape-secret"})
    assert ok_json.status_code == 200
    assert isinstance(ok_json.json(), dict)

    # A wrong token is not a missing one.
    assert client.get("/metrics", headers={"X-Metrics-Token": "wrong"}).status_code == 401

    # The second door to the same data.
    #
    # `/api/v1/health/metrics` renders the identical Prometheus text and was
    # open, because everything under the health prefix was exempt unless
    # somebody had remembered to name it. This test asserted 200 and called it
    # liveness -- it is not a probe, it is the operational map. It now takes the
    # same scrape token as `/metrics`, and liveness proper stays open below.
    assert client.get("/api/v1/health/metrics").status_code in (401, 403)
    assert client.get(
        "/api/v1/health/metrics", headers={"X-Metrics-Token": "scrape-secret"}
    ).status_code == 200

    # Liveness stays open: a probe needing a credential fails during a
    # credential outage.
    assert client.get("/api/v1/health/liveness").status_code == 200

def test_api_gateway_protected_endpoint_requires_auth():
    client = TestClient(app)
    # 1. No credentials -> 403
    res = client.get("/api/v1/events/recent")
    assert res.status_code == 403

    # 2. Forged / random cookie string (no API key) -> 401 so DataProvider.tsx
    # treats it as an unauthenticated session and redirects to /login instead of
    # stranding the browser on a 403 error state.
    client.cookies.set("sentinel_session", "fake_unverified_session_cookie")
    res_fake = client.get("/api/v1/events/recent")
    assert res_fake.status_code == 401

    # 3. Expired JWT token cookie (no API key) -> 401
    from services.api_gateway.dependencies import create_jwt_token, verify_session_token
    expired_jwt = create_jwt_token({"sub": "admin@sentinel.io"}, expires_in_seconds=-3600)
    client.cookies.set("sentinel_session", expired_jwt)
    res_expired = client.get("/api/v1/events/recent")
    assert res_expired.status_code == 401

    # 4. Valid JWT token cookie -> 200 (or passes auth dependency)
    valid_jwt = create_jwt_token({"sub": "admin@sentinel.io"}, expires_in_seconds=3600)
    is_valid, sub, *rest = verify_session_token(valid_jwt)
    assert is_valid is True
    assert sub == "admin@sentinel.io"

    # 5. Invalid / forged secret JWT -> False
    forged_jwt = create_jwt_token({"sub": "admin@sentinel.io"}, secret="wrong-secret-key")
    is_forged_valid, *rest = verify_session_token(forged_jwt)
    assert is_forged_valid is False

def test_websocket_auth_cryptographic_verification():
    import asyncio
    from unittest.mock import AsyncMock, MagicMock
    from services.api_gateway.dependencies import verify_websocket_api_key, create_jwt_token

    async def _run():
        # 1. Unauthenticated websocket
        ws_unauth = MagicMock()
        ws_unauth.cookies = {}
        ws_unauth.headers = {}
        ws_unauth.query_params = {}
        ws_unauth.close = AsyncMock()
        assert await verify_websocket_api_key(ws_unauth) is False
        ws_unauth.close.assert_called_with(code=4003, reason="Invalid API key or session cookie")

        # 2. Forged cookie websocket -> rejected
        ws_forged = MagicMock()
        ws_forged.cookies = {"sentinel_session": "forged_random_cookie_token"}
        ws_forged.headers = {}
        ws_forged.query_params = {}
        ws_forged.close = AsyncMock()
        assert await verify_websocket_api_key(ws_forged) is False

        # 3. Valid JWT session cookie websocket -> accepted
        valid_jwt = create_jwt_token({"sub": "ws_client@sentinel.io"}, expires_in_seconds=3600)
        ws_valid = MagicMock()
        ws_valid.cookies = {"sentinel_session": valid_jwt}
        ws_valid.headers = {}
        ws_valid.query_params = {}
        assert await verify_websocket_api_key(ws_valid) is True

    asyncio.run(_run())


# ── 2. ROUTE HELPERS & ENTITY NORMALIZATION ──────────────────────────────────

def test_get_clean_entity_label():
    assert get_clean_entity_label("Apple Inc", "AAPL") == "Apple Inc"
    assert get_clean_entity_label(None, "NVDA") == "NVDA"
    assert get_clean_entity_label(None, None) == "Global Entity"

def test_native_model_primary_entity_auto_derivation():
    cluster = CorrelationCluster(
        rule_id="RULE_01", rule_name="Test Rule", alert_tier=AlertTier.ALERT,
        trigger_event_id="evt_01", entity_ids=["NVDA"], entity_names=["NVIDIA Corp"],
        description="Test correlation"
    )
    assert cluster.primary_entity_id == "NVDA"
    assert cluster.primary_entity_name == "NVIDIA Corp"


# ── 3. MARKET SERIES ROUTE TEST ──────────────────────────────────────────────

def test_get_market_series_with_mock_db():
    async def _run():
        mock_db = AsyncMock()
        mock_db.query.return_value = [
            {"primary_entity_id": "BTCUSD", "primary_entity_name": "Bitcoin / USD", "occurred_at": "2026-08-05T12:00:00Z", "anomaly_score": 0.75, "financial_data": {"current_price": 67800.0, "volume": 12500}, "crypto_data": None},
            {"primary_entity_id": "TLT", "primary_entity_name": "iShares 20+ Year Treasury Bond ETF", "occurred_at": "2026-08-05T12:00:00Z", "anomaly_score": 0.40, "financial_data": {"current_price": 92.80, "volume": 45000}, "crypto_data": None}
        ]
        res = await get_market_series(symbols="BTCUSD,TLT", limit=20, db=mock_db)
        assert "BTCUSD" in res["symbols"]
        assert "TLT" in res["symbols"]
        assert "BTCUSD" in res["series"]

    asyncio.run(_run())


# ── 4. RAW & NORMALIZED EVENT MODEL CONTRACTS ────────────────────────────────

def test_raw_event_auto_generates_fields():
    payload = {"source": "news_scraper", "raw_payload": {"title": "Test Headline"}}
    event = RawEvent(**payload)
    assert event.event_id is not None
    assert event.source == "news_scraper"
    assert event.envelope.payload_hash != ""

def test_raw_ingest_envelope_auto_generates_fields_and_sha256_hash():
    raw_payload = {"ticker": "AAPL", "price": 180.5, "volume": 1000}
    env = RawIngestEnvelope(source_id="alpaca_options", payload=raw_payload)
    assert env.source_id == "alpaca_options"
    assert env.payload_hash == compute_payload_hash(raw_payload)

def test_normalized_event_rejects_invalid_anomaly_score():
    valid_data = {
        "event_id": "123e4567-e89b-12d3-a456-426614174000", "type": EventType.HEADLINE,
        "occurred_at": datetime.now(timezone.utc), "collected_at": datetime.now(timezone.utc),
        "source": "reuters", "primary_entity": {"id": "ent_1", "name": "Taiwan", "type": "country", "flags": []},
        "anomaly_score": 1.5
    }
    with pytest.raises(ValidationError) as exc_info:
        NormalizedEvent(**valid_data)
    assert "anomaly_score" in str(exc_info.value)

def test_parse_occ_option_symbol():
    call_res = parse_occ_option_symbol("AAPL240816C00220000")
    assert call_res == {"ticker": "AAPL", "expiry": "2024-08-16", "option_type": "CALL", "strike": 220.0}

def test_payload_readability_and_summaries():
    now = datetime.now(timezone.utc)
    event = NormalizedEvent(
        type=EventType.OPTIONS_FLOW, occurred_at=now, source="alpaca_options",
        primary_entity=Entity(id="AAPL", name="Apple Inc.", type=EntityType.COMPANY),
        headline="Apple Inc $1.5M Call Option Sweep", anomaly_score=0.88,
        financial_data=FinancialData(ticker="AAPL", premium_usd=1500000.0)
    )
    summary_text = event.to_readable_summary()
    assert "[OPTIONS_FLOW]" in summary_text
    assert "Apple Inc." in summary_text


def test_covered_call_endpoint():
    from unittest.mock import AsyncMock
    from fastapi.testclient import TestClient
    from services.api_gateway.routes.main import app
    from services.api_gateway.dependencies import get_redis_optional, create_jwt_token

    client = TestClient(app)
    client.cookies.set("sentinel_session", create_jwt_token({"sub": "admin@sentinel.io"}))

    mock_redis = AsyncMock()
    mock_redis.raw.get.return_value = None
    app.dependency_overrides[get_redis_optional] = lambda: mock_redis

    try:
        # 1. Explicit current_price supplied -> succeeds
        response = client.get(
            "/api/v1/radar/options/covered-calls?ticker=NVDA&z_score=2.8&current_price=130.0"
        )
        assert response.status_code == 200
        data = response.json()
        assert data["strategy"] == "COVERED_CALL_OVERLAY"
        assert data["ticker"] == "NVDA"
        assert data["recommended_strike"] > 130.0
        assert "risk_free_rate_note" in data

        # 2. current_price omitted & not in Redis -> returns HTTP 400 explicit error (no fabricated default)
        mock_redis.raw.get.side_effect = lambda k: None
        err_res = client.get(
            "/api/v1/radar/options/covered-calls?ticker=NVDA&z_score=2.8"
        )
        assert err_res.status_code == 400
        assert "No live price cached" in err_res.json()["detail"]

        # 3. current_price omitted & found in Redis cache -> retrieves cached price and succeeds
        mock_redis.raw.get.side_effect = lambda k: "135.5" if "quotes" in k else None
        cached_res = client.get(
            "/api/v1/radar/options/covered-calls?ticker=NVDA&z_score=2.8"
        )
        assert cached_res.status_code == 200
        assert cached_res.json()["underlying_price"] == 135.5
    finally:
        app.dependency_overrides.pop(get_redis_optional, None)


def test_fetch_on_the_spot_historical_2y_yield():
    import asyncio
    from unittest.mock import AsyncMock
    from services.api_gateway.routes.radar import fetch_on_the_spot_historical

    async def _run():
        mock_redis = AsyncMock()
        mock_redis.raw.get.return_value = None

        # Fetch for 2Y Treasury Yield symbols
        pts = await fetch_on_the_spot_historical("US2Y", limit=10, redis=mock_redis)
        assert isinstance(pts, list)
        assert len(pts) > 0
        p = pts[-1]
        assert "price" in p
        assert "provider" in p
        assert "source_type" in p
        # Ensure yield is realistic (e.g. 1% to 10%)
        assert 0.5 <= p["price"] <= 15.0

    asyncio.run(_run())


def test_candles_multi_timeframe_and_cagg_fallback():
    from services.api_gateway.dependencies import get_redis_optional, get_db_optional, create_jwt_token
    client = TestClient(app)
    client.cookies.set("sentinel_session", create_jwt_token({"sub": "admin@sentinel.io"}))

    # 1. Multi-timeframe invalid timeframe validation
    inv_res = client.get("/api/v1/radar/candles/NVDA?timeframe=invalid_tf")
    assert inv_res.status_code == 400

    # 2. Database CAGG fallback when Redis is empty
    mock_redis = MagicMock()
    mock_redis.raw.lrange = AsyncMock(return_value=[])  # Cold cache

    mock_db = MagicMock()
    mock_db.query = AsyncMock(return_value=[
        {"ts": datetime(2026, 8, 14, 14, 0, 0, tzinfo=timezone.utc), "open": 130.0, "high": 132.0, "low": 129.5, "close": 131.5, "volume": 50000.0}
    ])

    app.dependency_overrides[get_redis_optional] = lambda: mock_redis
    app.dependency_overrides[get_db_optional] = lambda: mock_db

    try:
        for tf in ["1m", "5m", "15m", "1h", "1d", "1w", "1M"]:
            res = client.get(f"/api/v1/radar/candles/NVDA?timeframe={tf}&limit=10")
            assert res.status_code == 200
            data = res.json()
            assert data["ticker"] == "NVDA"
            assert data["timeframe"] == tf
            assert data["count"] == 1
            assert data["candles"][0]["close"] == 131.5
    finally:
        app.dependency_overrides.pop(get_redis_optional, None)
        app.dependency_overrides.pop(get_db_optional, None)


def test_covered_calls_zscore_view_lookup():
    from services.api_gateway.dependencies import get_redis_optional, get_db_optional, create_jwt_token
    client = TestClient(app)
    client.cookies.set("sentinel_session", create_jwt_token({"sub": "admin@sentinel.io"}))

    mock_redis = MagicMock()
    mock_redis.raw.get = AsyncMock(side_effect=lambda k: "130.0" if "quotes" in k else None)

    mock_db = MagicMock()
    mock_db.query_one = AsyncMock(return_value={"z_score": 3.1})

    app.dependency_overrides[get_redis_optional] = lambda: mock_redis
    app.dependency_overrides[get_db_optional] = lambda: mock_db

    try:
        # Omit z_score -> triggers query against tradfi_bars_5m_zscore view (§2.6)
        res = client.get("/api/v1/radar/options/covered-calls?ticker=NVDA")
        assert res.status_code == 200
        data = res.json()
        assert data["strategy"] == "COVERED_CALL_OVERLAY"
        assert data["ticker"] == "NVDA"
        assert data["underlying_price"] == 130.0
    finally:
        app.dependency_overrides.pop(get_redis_optional, None)
        app.dependency_overrides.pop(get_db_optional, None)


def test_broker_execution_order_dispatch():
    from services.api_gateway.dependencies import (
        create_jwt_token,
        get_db_optional,
        get_redis_client,
    )
    client = TestClient(app)
    # ADMIN, because this route now requires it -- matching POST
    # /portfolio/orders, which reaches the same venue and always has.
    #
    # The cookie here said `admin@sentinel.io` and minted a token with the
    # default role, which is ANALYST. That is exactly the hazard portfolio.py
    # documents: the address in a session says nothing about the principal, so
    # gating order entry at ANALYST makes every signed-in visitor an order-entry
    # principal.
    client.cookies.set(
        "sentinel_session",
        create_jwt_token({"sub": "admin@sentinel.io"}, role="ADMIN"),
    )

    mock_redis = MagicMock()
    mock_redis.raw.get = AsyncMock(return_value=None)
    app.dependency_overrides[get_redis_client] = lambda: mock_redis

    # A durable store, because the route now refuses to place an order it
    # cannot record. That refusal is the point -- an executed-but-unaudited
    # trade is not a recoverable state -- so the test supplies a ledger rather
    # than the route dropping the requirement.
    mock_db = MagicMock()
    mock_db.execute = AsyncMock(return_value=None)
    mock_db.query = AsyncMock(return_value=[])
    mock_db.query_one = AsyncMock(return_value=None)
    app.dependency_overrides[get_db_optional] = lambda: mock_db

    try:
        order_payload = {
            "ticker": "NVDA",
            "action": "BUY",
            "order_type": "Limit",
            "entry_price": 220.0,
            "target_price": 245.0,
            "stop_loss": 210.0,
            "position_size_usd": 10000.0,
            "kelly_allocation_pct": 5.0,
        }
        res = client.post("/api/v1/trading/orders/execute", json=order_payload)
        assert res.status_code == 200
        data = res.json()
        assert data["status"] in ("EXECUTIVE_FILLED", "SUBMITTED")
        assert data["ticker"] == "NVDA"
        assert data["action"] == "BUY"
        # Whole shares: a protected order goes to the venue as a bracket, and
        # brackets are rejected on fractional quantities. The previous
        # assertion (45.45) encoded a quantity no broker would accept.
        assert data["units"] == float(int(10000.0 / 220.0))
        assert data["entry_price"] > 0
        assert "broker" in data
        # The profit target must be what the broker accepted. It used to be
        # echoed straight back from the request while no take-profit leg was
        # ever submitted, so a filled position had no exit.
        assert data["bracket_submitted"] is True
        assert data["target_price"] == 245.0
        assert data["stop_loss"] == 210.0

        # And the half this never checked: an ordinary session is refused.
        # Without this the role gate could be removed and every assertion
        # above would still pass.
        client.cookies.set(
            "sentinel_session",
            create_jwt_token({"sub": "analyst@sentinel.io"}, role="ANALYST"),
        )
        refused = client.post("/api/v1/trading/orders/execute", json=order_payload)
        assert refused.status_code == 403, (
            "an ANALYST session must not be able to place an order: session "
            "cookies resolve to ANALYST by default"
        )
    finally:
        app.dependency_overrides.pop(get_redis_client, None)
        app.dependency_overrides.pop(get_db_optional, None)


def test_social_twitter_poller_rss_parsing():
    import importlib.util
    from pathlib import Path
    root_dir = Path(__file__).resolve().parents[1]
    soc_path = root_dir / "services" / "collector-social" / "main.py"
    spec_soc = importlib.util.spec_from_file_location("collector_social", soc_path)
    soc_mod = importlib.util.module_from_spec(spec_soc)
    spec_soc.loader.exec_module(soc_mod)

    poll_twitter_handle = soc_mod.poll_twitter_handle
    SocialDeduplicator = soc_mod.SocialDeduplicator

    rss_sample = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
        <channel>
            <title>@sentdefender - X/Twitter RSS</title>
            <item>
                <title>Breaking: Shipping traffic through Bab el-Mandeb rerouting due to elevated drone threats.</title>
                <description><![CDATA[Satellite analysis confirms commercial container carriers altering transit corridors.]]></description>
                <link>https://x.com/sentdefender/status/1890000000000000001</link>
                <guid>1890000000000000001</guid>
            </item>
        </channel>
    </rss>"""

    class MockResp:
        status = 200
        async def text(self):
            return rss_sample
        async def __aenter__(self):
            return self
        async def __aexit__(self, exc_type, exc_val, exc_tb):
            pass

    class MockSession:
        def get(self, url, timeout=None):
            return MockResp()

    async def _run_test():
        mock_redis = MagicMock()
        mock_redis.raw.zscore = AsyncMock(return_value=None)
        mock_redis.raw.pipeline = MagicMock(return_value=MagicMock(execute=AsyncMock()))
        dedup = SocialDeduplicator(mock_redis)

        mock_producer = MagicMock()
        mock_producer.send = AsyncMock()

        session = MockSession()
        count = await poll_twitter_handle(session, mock_producer, dedup, "sentdefender", "geopolitical", 0.65)
        assert count == 1
        assert mock_producer.send.called

    asyncio.run(_run_test())



