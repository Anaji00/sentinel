"""Wave 5 verification tests: non-price alerts, digest preview, collector transparency, and Section 11 C public-preview guardrails."""
from __future__ import annotations

from datetime import date, datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict

import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


# ---------------------------------------------------------------------------
# 1. Non-price opt-in alert rules & HTML digest
# ---------------------------------------------------------------------------


def test_opt_in_non_price_alert_builders_and_town_addressing():
    from shared.utils import notifications as nt

    today = date(2026, 12, 29)
    notices = (
        nt.earnings_48h_notices([{"ticker": "nvda", "report_date": date(2026, 12, 30), "hour": "amc"}], today)
        + nt.congress_trade_notices([{"id": 9, "ticker": "nvda", "member": "Sen. Doe", "tx_type": "purchase", "amount_range": "$50K-$100K", "filed_date": "2026-12-28"}])
        + nt.fda_catalyst_notices([{"nct_id": "NCT01234567", "ticker": "LLY", "title": "Obesity Phase 3", "phase": "Phase 3", "primary_completion_date": date(2027, 1, 5)}], today)
        + nt.dark_ship_notices([{"id": "inc-1", "area": "hormuz", "title": "Tanker approached by small craft"}])
        + nt.local_town_notices([{"hazard_id": "haz-1", "state": "CA", "title": "Coastal flood warning", "severity": "high", "details": "Bay Area"}])
    )
    assert len(notices) == 5

    # Default prefs keep opt-in rules off so existing users are never spammed
    default_out = nt.address(notices, ["NVDA", "LLY"], {}, 0, today.isoformat(), town={"agency": "Oakland PD", "state": "CA"})
    assert default_out == []

    # Opting into all 5 delivers matching ticker, global maritime, and state-matched local notices
    opted = {"earnings": True, "congress": True, "fda": True, "maritime": True, "local": True}
    opted_out = nt.address(notices, ["NVDA", "LLY"], opted, 0, today.isoformat(), town={"agency": "Oakland PD", "state": "CA"})
    assert {n.kind for n in opted_out} == {"earnings", "congress", "fda", "maritime", "local"}

    # Different state does not get CA local notice
    tx_out = nt.address(notices, ["NVDA"], opted, 0, today.isoformat(), town={"agency": "Austin PD", "state": "TX"})
    assert "local" not in {n.kind for n in tx_out}
    assert "maritime" in {n.kind for n in tx_out}


def test_digest_html_escapes_untrusted_text():
    from shared.utils import notifications as nt

    html = nt.digest_html(
        [{"kind": "filing", "title": "<script>alert(1)</script>", "body": "Body & details", "url": "/stock/NVDA"}],
        "https://sentinel.example",
    )
    assert "<script>" not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "https://sentinel.example/stock/NVDA" in html


async def test_me_preferences_saved_filters_and_digest_preview(monkeypatch):
    from services.api_gateway.routes import me
    from shared.utils import mailer

    monkeypatch.setattr(mailer, "is_configured", lambda: False)

    class _DB:
        def __init__(self) -> None:
            self.prefs: Dict[str, Any] = {}

        async def query_one(self, sql: str, owner: str):
            return {"prefs": self.prefs[owner]} if owner in self.prefs else None

        async def execute(self, sql: str, owner: str, prefs: Any):
            self.prefs[owner] = prefs

        async def query(self, sql: str, owner: str):
            return [
                {
                    "id": 1,
                    "kind": "earnings",
                    "ticker": "NVDA",
                    "title": "Earnings ahead for NVDA: tomorrow",
                    "body": "NVDA is scheduled to report earnings on 2026-12-30 (amc).",
                    "url": "/stock/NVDA",
                    "created_at": datetime(2026, 12, 29, tzinfo=timezone.utc),
                }
            ]

    db = _DB()
    req = SimpleNamespace(state=SimpleNamespace(identity="session:alice@example.com"))
    patched = await me.patch_preferences(
        {"notify": {"earnings": True}, "saved_filters": {"cases:open_high": {"status": "OPEN", "priority": "HIGH"}}},
        req,
        db=db,
    )
    assert patched["email_configured"] is False
    assert patched["notify"]["earnings"] is True
    assert patched["notify"]["call"] is True  # partial notify merge preserves core defaults
    assert patched["saved_filters"]["cases:open_high"]["priority"] == "HIGH"

    preview = await me.get_digest_preview(req, db=db)
    assert preview["email_configured"] is False
    assert preview["recipient"] == "alice@example.com"
    assert preview["item_count"] == 1
    assert "Earnings ahead for NVDA" in preview["text"]
    assert "Earnings ahead for NVDA" in preview["html"]


# ---------------------------------------------------------------------------
# 2. Collector Transparency Strip (#12)
# ---------------------------------------------------------------------------


async def test_collector_transparency_lists_all_14_collectors_and_12_fetchers():
    from services.api_gateway.routes.system import collector_transparency

    class _DB:
        async def query(self, sql: str, *params):
            return [
                {"src": "collector-tradfi", "typ": "tradfi", "events_24h": 420, "newest_at": datetime(2026, 12, 29, 8, 0, tzinfo=timezone.utc)},
            ]

        async def query_one(self, sql: str, *params):
            if "fdic_bank_stress" in sql:
                return {"n": 0, "latest": None}
            if "cloud_infra_outages" in sql:
                raise RuntimeError("table locked")
            return {"n": 150, "latest": date(2026, 12, 28)}

    class _Redis:
        def __init__(self) -> None:
            self.raw = self
            self.stored: dict[str, str] = {}

        async def get(self, key: str):
            if key == "sentinel:telemetry:integrity_check":
                return '{"ok": true}'
            return self.stored.get(key)

        async def set(self, key: str, val: str, ex: int | None = None):
            self.stored[key] = val
            return True

        async def zcard(self, key: str):
            return 3 if "deferred" in key else 0

        async def llen(self, key: str):
            return 1 if "replay_queue" in key else 0

    redis = _Redis()
    out = await collector_transparency(db=_DB(), redis=redis)
    assert out["collector_count"] == 14
    assert out["fetcher_count"] == 12
    assert len(out["collectors"]) == 14
    assert len(out["external_fetchers"]) == 12
    tradfi = next(c for c in out["collectors"] if c["service"] == "collector-tradfi")
    assert tradfi["status"] == "live" and tradfi["events_24h"] == 420
    fdic = next(f for f in out["external_fetchers"] if f["table"] == "fdic_bank_stress")
    assert fdic["status"] == "empty"
    cloud = next(f for f in out["external_fetchers"] if f["table"] == "cloud_infra_outages")
    assert cloud["status"] == "unavailable"
    assert "cloud_infra_outages" in out["unavailable"]
    assert "api:health:collectors:v1" not in redis.stored
    assert out["dlq"] == {"deferred": 3, "replay_queue": 1}
    assert out["integrity"] == {"ok": True}


# ---------------------------------------------------------------------------
# 3. Section 11 C Public-Preview Security Guardrails
# ---------------------------------------------------------------------------


def test_public_preview_is_closed_unless_switched_on(monkeypatch):
    from services.api_gateway.routes.main import app

    monkeypatch.delenv("PUBLIC_PREVIEW_PAGES", raising=False)
    client = TestClient(app)
    for path in ("/api/v1/public-preview", "/api/v1/methodology", "/api/v1/places"):
        assert client.get(path).status_code in (401, 403), path
    # Switched on without a store to count visitors in, it is refused rather than left without a limit.
    monkeypatch.setenv("PUBLIC_PREVIEW_PAGES", "1")
    monkeypatch.setattr(app.state, "redis", None, raising=False)
    assert client.get("/api/v1/public-preview").status_code == 503


def test_public_preview_allows_exact_get_and_blocks_operator_and_mutating_routes(monkeypatch):
    from services.api_gateway import dependencies as deps
    from services.api_gateway.routes.main import app

    async def _allow(*args, **kwargs):
        return True

    monkeypatch.setenv("PUBLIC_PREVIEW_PAGES", "1")
    monkeypatch.setattr(deps, "check_rate_limit", _allow)
    monkeypatch.setattr(app.state, "redis", object(), raising=False)
    client = TestClient(app)

    # Exact GET-only public preview works anonymously
    res = client.get("/api/v1/public-preview")
    assert res.status_code == 200
    body = res.json()
    assert body["mode"] == "read_only_preview"
    assert body["coverage"]["collector_services"] == 14
    assert "Paper trading only" in body["disclaimer"]

    # Mutating methods & heavy/operator/detail routes remain strictly closed anonymously
    assert client.post("/api/v1/public-preview").status_code in (401, 403, 405)
    assert client.post("/api/v1/stocks/NVDA/thesis").status_code in (401, 403)
    assert client.post("/api/v1/alerts", json={"ticker": "NVDA", "direction": "above", "level": 100}).status_code in (401, 403)
    assert client.get("/api/v1/places/hormuz").status_code in (401, 403)
    assert client.get("/api/v1/places/hormuz/replay").status_code in (401, 403)
    assert client.get("/api/v1/health/collectors").status_code in (401, 403)
    assert client.get("/api/v1/health/secrets").status_code in (401, 403)
    assert client.get("/api/v1/integrations").status_code in (401, 403)
    assert client.get("/api/v1/flags").status_code in (401, 403)
    assert client.get("/api/v1/watchlists/equities").status_code in (401, 403)


def test_public_preview_enforces_pre_auth_per_ip_rate_limit(monkeypatch):
    from services.api_gateway import dependencies as deps
    from services.api_gateway.routes.main import app

    async def _deny(*args, **kwargs):
        return False

    monkeypatch.setenv("PUBLIC_PREVIEW_PAGES", "1")
    monkeypatch.setattr(deps, "check_rate_limit", _deny)
    prev_redis = getattr(app.state, "redis", None)
    app.state.redis = object()
    try:
        res = TestClient(app).get("/api/v1/public-preview")
        assert res.status_code == 429
    finally:
        app.state.redis = prev_redis
