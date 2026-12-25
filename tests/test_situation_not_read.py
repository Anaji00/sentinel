"""The situation room names the inputs it could not read, so no page has to take their silence for calm."""

import json
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import pytest

from services.api_gateway.routes import intel_hub
from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
from shared.utils.country_risk import COUNTRY_RISK_KEY
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
from shared.utils.volatility import REALISED_VOL_KEY


class _Redis:
    def __init__(self, store: Dict[str, Any]) -> None:
        self.store = store
        self.raw = self

    async def get(self, key: str) -> Optional[str]:
        value = self.store.get(key)
        return value if value is None or isinstance(value, str) else json.dumps(value)


def _ago(hours: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()


def _quiet_store(**changes: Any) -> Dict[str, Any]:
    feeds = {name: {"state": "ok"} for name in ("ioda", "gpsjam", "gdacs", "swpc", "eonet")}
    feeds["reliefweb"] = {"state": "not_set_up"}
    store: Dict[str, Any] = {
        OSINT_FEEDS_REDIS_KEY: {"updated_at": _ago(0.5), "feeds": feeds},
        PORTWATCH_CHOKEPOINTS_KEY: {"generated_at": _ago(5), "chokepoints": []},
        REALISED_VOL_KEY: "12.0",
    }
    store.update(changes)
    return store


async def _room(store: Dict[str, Any]) -> Dict[str, Any]:
    return await intel_hub.get_situation_room(db=None, redis=_Redis(store), _user={})


@pytest.mark.asyncio
async def test_everything_read_and_quiet_leaves_nothing_unread() -> None:
    room = await _room(_quiet_store())
    assert room["executive_digest"]["threat_posture"] == "CALM"
    # ReliefWeb is not set up, but no crisis playbook reads it.
    assert room["not_read"] == []


@pytest.mark.asyncio
async def test_an_empty_cache_is_named_not_calm() -> None:
    room = await _room({})
    assert room["not_read"] == ["outage, jamming and disaster feeds", "ship traffic", "market volatility"]


@pytest.mark.asyncio
async def test_a_failing_feed_inside_a_fresh_snapshot_is_named() -> None:
    store = _quiet_store()
    store[OSINT_FEEDS_REDIS_KEY]["feeds"]["ioda"] = {"state": "failing"}
    del store[OSINT_FEEDS_REDIS_KEY]["feeds"]["gpsjam"]
    assert (await _room(store))["not_read"] == ["internet outages", "GPS jamming"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stamp", [_ago(60), None, "not a time"])
async def test_old_or_undated_ship_traffic_does_not_count_as_read(stamp: Optional[str]) -> None:
    room = await _room(_quiet_store(**{PORTWATCH_CHOKEPOINTS_KEY: {"generated_at": stamp, "chokepoints": []}}))
    assert room["not_read"] == ["ship traffic"]


@pytest.mark.asyncio
@pytest.mark.parametrize("vol,mood", [("12.0", "risk_on_expansion"), (None, "unknown")])
async def test_portfolio_radar_has_no_market_mood_without_volatility(monkeypatch: pytest.MonkeyPatch, vol: Optional[str], mood: str) -> None:
    async def _signals(ticker: str, **_: Any) -> Dict[str, Any]:
        return {"ticker": ticker, "conviction": {}}

    monkeypatch.setattr(intel_hub, "get_stock_signals", _signals)
    report = await intel_hub.get_portfolio_radar(tickers="NVDA", db=None, redis=_Redis(_quiet_store(**{REALISED_VOL_KEY: vol})), _user={})
    assert report["macro_regime"] == mood


@pytest.mark.asyncio
async def test_the_morning_brief_says_whether_hotspots_were_read() -> None:
    assert (await intel_hub.get_morning_brief(db=None, redis=_Redis({}), _user={}))["hotspots_read"] is False
    readings = {COUNTRY_RISK_KEY: {"countries": [{"key": "IR", "name": "Iran", "score": 10.0}]}}
    assert (await intel_hub.get_morning_brief(db=None, redis=_Redis(readings), _user={}))["hotspots_read"] is True
