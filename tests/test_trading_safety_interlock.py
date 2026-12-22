"""Unit tests for PR-1 live-trading interlocks and paper-only Alpaca asset URLs."""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_alpaca_broker_live_requires_confirm(monkeypatch: pytest.MonkeyPatch) -> None:
    from shared.broker import LIVE_TRADING_CONFIRMATION, LiveTradingNotArmed
    from shared.broker.alpaca import AlpacaBroker

    monkeypatch.delenv("ALPACA_LIVE_CONFIRM", raising=False)
    with pytest.raises(LiveTradingNotArmed):
        AlpacaBroker(api_key="k", secret_key="s", paper=False)

    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", "wrong-value")
    with pytest.raises(LiveTradingNotArmed):
        AlpacaBroker(api_key="k", secret_key="s", paper=False)

    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", LIVE_TRADING_CONFIRMATION)
    live = AlpacaBroker(api_key="k", secret_key="s", paper=False)
    assert live.paper is False
    assert live.base_url == "https://api.alpaca.markets/v2"


def test_alpaca_broker_supports_alpaca_api_secret_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    from shared.broker.alpaca import AlpacaBroker

    monkeypatch.delenv("ALPACA_SECRET_KEY", raising=False)
    monkeypatch.setenv("ALPACA_API_SECRET", "fallback-secret")
    broker = AlpacaBroker(api_key="k", paper=True)
    assert broker.secret_key == "fallback-secret"


def test_scenarios_get_execution_broker_refuses_unarmed_live(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes.scenarios import get_execution_broker
    from shared.broker import LIVE_TRADING_CONFIRMATION, LiveTradingNotArmed

    monkeypatch.setenv("ENABLE_LIVE_BROKER", "true")
    monkeypatch.setenv("ALPACA_PAPER", "false")
    monkeypatch.setenv("ALPACA_API_KEY", "test-key")
    monkeypatch.setenv("ALPACA_API_SECRET", "test-secret")
    monkeypatch.delenv("ALPACA_SECRET_KEY", raising=False)
    monkeypatch.delenv("ALPACA_LIVE_CONFIRM", raising=False)

    with pytest.raises(LiveTradingNotArmed):
        get_execution_broker()

    monkeypatch.setenv("ALPACA_LIVE_CONFIRM", LIVE_TRADING_CONFIRMATION)
    broker = get_execution_broker()
    assert broker.paper is False


def test_scenarios_get_execution_broker_defaults_to_paper_alpaca(monkeypatch: pytest.MonkeyPatch) -> None:
    from services.api_gateway.routes.scenarios import get_execution_broker

    monkeypatch.setenv("ENABLE_LIVE_BROKER", "true")
    monkeypatch.delenv("ALPACA_PAPER", raising=False)
    monkeypatch.setenv("ALPACA_API_KEY", "test-key")
    monkeypatch.setenv("ALPACA_SECRET_KEY", "test-secret")
    monkeypatch.delenv("ALPACA_LIVE_CONFIRM", raising=False)

    broker = get_execution_broker()
    assert broker.paper is True


def test_auto_trader_run_once_refuses_live_broker() -> None:
    from services.agents.auto_trader import AutoTrader

    trader = AutoTrader(db=None, redis=None, broker=SimpleNamespace(paper=False))
    with pytest.raises(RuntimeError, match="refuses a live venue"):
        asyncio.run(trader.run_once())


def test_asset_universe_and_collector_radar_exclude_live_alpaca_url() -> None:
    from shared.utils.asset_universe import ALPACA_ASSET_URLS

    assert ALPACA_ASSET_URLS
    assert all("://api.alpaca.markets" not in u for u in ALPACA_ASSET_URLS)
    assert all("paper-api.alpaca.markets" in u for u in ALPACA_ASSET_URLS)

    radar_src = (ROOT / "services" / "collector-radar" / "main.py").read_text(encoding="utf-8")
    assert "://api.alpaca.markets" not in radar_src
