"""Tests for PR-2: 401 session revocation, metrics token gate, RBAC, throttling, WS origin, and logout."""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from services.api_gateway import dependencies as deps
from services.api_gateway.routes.main import app
from shared.utils.rbac import Role


def test_revoked_session_returns_401_without_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(deps, "verify_session_token", lambda _c: (True, "user@example.com", "VIEWER"))

    async def _revoked(*_a):
        return True

    monkeypatch.setattr(deps, "_session_revoked", _revoked)
    client = TestClient(app)
    client.cookies.set("sentinel_session", "valid-but-revoked")
    res = client.get("/api/v1/events/recent")
    assert res.status_code == 401


def test_missing_credentials_still_returns_403() -> None:
    client = TestClient(app)
    assert client.get("/api/v1/events/recent").status_code == 403


def test_api_v1_metrics_enforces_scrape_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(deps, "METRICS_TOKEN", "scrape-secret")
    client = TestClient(app)
    assert client.get("/api/v1/metrics").status_code in (401, 403)
    assert client.get("/api/v1/metrics", headers={"X-Metrics-Token": "wrong"}).status_code == 401
    assert client.get("/api/v1/metrics", headers={"X-Metrics-Token": "scrape-secret"}).status_code == 200


def test_backtest_detail_requires_analyst_role() -> None:
    client = TestClient(app)
    viewer = {"sentinel_session": deps.create_jwt_token({"sub": "viewer@example.com"}, role="VIEWER")}
    assert client.get("/api/v1/backtest/results/covered_call_nvda", cookies=viewer).status_code == 403


def test_scenarios_request_requires_analyst_and_throttles(monkeypatch: pytest.MonkeyPatch) -> None:
    client = TestClient(app)
    viewer = {"sentinel_session": deps.create_jwt_token({"sub": "viewer@example.com"}, role="VIEWER")}
    assert client.post("/api/v1/scenarios/request", cookies=viewer, json={"topic": "Oil shock"}).status_code == 403

    from services.api_gateway.routes import scenarios as sc_mod

    monkeypatch.setattr(sc_mod, "check_rate_limit", AsyncMock(return_value=False))
    monkeypatch.setattr(app.state, "redis", object(), raising=False)
    analyst = {"sentinel_session": deps.create_jwt_token({"sub": "analyst@example.com"}, role="ANALYST")}
    assert client.post("/api/v1/scenarios/request", cookies=analyst, json={"topic": "Oil shock"}).status_code == 429


def test_oidc_callback_rate_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes import oidc as oidc_mod

    monkeypatch.setattr(oidc_mod.oidc, "is_configured", lambda: True)
    monkeypatch.setattr(oidc_mod, "check_rate_limit", AsyncMock(return_value=False))
    monkeypatch.setattr(app.state, "db", object(), raising=False)
    monkeypatch.setattr(app.state, "redis", object(), raising=False)
    client = TestClient(app)
    res = client.post("/api/v1/auth/oidc/callback", json={"code": "abc", "state": "12345678"})
    assert res.status_code == 429


def test_websocket_origin_allowed_prod_and_ipv6(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PUBLIC_BASE_URL", raising=False)
    monkeypatch.delenv("CORS_ALLOWED_ORIGINS", raising=False)
    monkeypatch.setenv("SENTINEL_ENV", "production")

    assert deps.websocket_origin_allowed({"origin": "http://localhost:3000", "host": "sentinel.example"}) is False
    assert deps.websocket_origin_allowed({"origin": "http://[::1]:3000", "host": "[::1]:8000"}) is True
    assert deps.websocket_origin_allowed({"origin": "ftp://sentinel.example", "host": "sentinel.example"}) is False

    monkeypatch.setenv("SENTINEL_ENV", "development")
    assert deps.websocket_origin_allowed({"origin": "http://localhost:3000", "host": "sentinel.example"}) is True


def test_auth_session_and_logout_endpoints(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes import auth as auth_mod

    revoked: list[str] = []

    async def _fake_revoke(_redis, email: str) -> None:
        revoked.append(email)

    monkeypatch.setattr(auth_mod, "revoke_sessions", _fake_revoke)
    monkeypatch.setattr(app.state, "redis", object(), raising=False)
    token = deps.create_jwt_token({"sub": "alice@example.com"}, role="ANALYST")
    client = TestClient(app)

    s_res = client.get("/api/v1/auth/session", cookies={"sentinel_session": token})
    assert s_res.status_code == 200
    assert s_res.json() == {"authenticated": True, "user": {"email": "alice@example.com", "role": Role.ANALYST.value}}

    l_res = client.post("/api/v1/auth/logout", cookies={"sentinel_session": token})
    assert l_res.status_code == 200
    assert l_res.json() == {"success": True}
    assert revoked == ["alice@example.com"]


def test_login_throttle_fails_closed_outside_dev(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes import auth as auth_mod

    monkeypatch.setenv("SENTINEL_ENV", "production")
    with pytest.raises(HTTPException) as exc:
        asyncio.run(auth_mod._throttle(None, "attempt", object()))  # type: ignore[arg-type]
    assert exc.value.status_code == 503
