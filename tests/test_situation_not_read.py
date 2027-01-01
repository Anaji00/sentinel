"""The situation room names the inputs it could not read, so no page has to take their silence for calm."""

import json
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import pytest

from services.api_gateway.routes import intel_hub
from services.api_gateway.routes.places import PlaceCard
from shared.utils import sensitive_places as sp
from shared.utils import tracker_watch
from shared.utils.ais_area_store import RECORD_KEY
from shared.utils.ais_areas import OPEN_WATERS, AreaClocks
from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
from shared.utils.conflict_zones import FEED_STATUS_KEY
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
        FEED_STATUS_KEY: {"gdelt": {"state": "ok"}, "nga_warnings": {"state": "ok"}},
        "sentinel:heartbeat:collector-ais": {"ts": _ago(0), "metadata": {"feed_silent_seconds": 5}},
    }
    store.update(changes)
    return store


def _card(key: str, ratio: float, *, newest: Optional[date] = None, attacks: Optional[int] = 0) -> PlaceCard:
    place, newest = sp.PLACES[key], newest or date.today() - timedelta(days=5)
    count = sp.Count(source=sp.PORTWATCH, label="PortWatch", per_day=ratio * 100, normal_per_day=100, ratio=ratio, newest=newest, fresh=True)
    said = sp.judge(place, [count], attacks)
    return PlaceCard(key=key, name=place.name, why=place.why, counts=[count], attacks_7d=attacks, **said.model_dump())


@pytest.fixture(autouse=True)
def waters(monkeypatch: pytest.MonkeyPatch) -> List[PlaceCard]:
    """Five open waters, for a test to change."""
    cards = [_card(key, 0.95) for key in sp.PLACES]

    async def _cards(db: Any, redis: Any) -> List[PlaceCard]:
        return cards

    monkeypatch.setattr(intel_hub, "_place_cards", _cards)
    return cards


async def _room(store: Dict[str, Any]) -> Dict[str, Any]:
    return await intel_hub.get_situation_room(db=None, redis=_Redis(store), _user={})


@pytest.mark.asyncio
async def test_everything_read_and_quiet_leaves_nothing_unread() -> None:
    room = await _room(_quiet_store())
    assert room["executive_digest"]["threat_posture"] == "CALM"
    assert room["not_read"] == [] and room["places"] == []
    # Named since 25 Dec 2026, but apart: no crisis playbook reads ReliefWeb, so it does not stop a page saying calm.
    assert room["also_not_read"] == ["ReliefWeb (not set up)"]


@pytest.mark.asyncio
async def test_a_ship_tracker_that_shrank_is_named_and_one_that_works_is_not() -> None:
    now = datetime.now(timezone.utc).timestamp()
    lists = {tracker_watch.GULF: {"now": 310, "low_since": now - 3 * 3600, "usual": 1980}, tracker_watch.RED_SEA: {"now": 480}}
    room = await _room(_quiet_store(**{tracker_watch.RECORD_KEY: {"looked_at": now, "lists": lists}}))
    assert room["not_read"] == [] and room["also_not_read"][1:] == ["most names of ships (the Gulf: 310 ships, usually about 1,980)"]


@pytest.mark.asyncio
async def test_waters_no_ship_is_heard_from_are_named_while_the_feed_as_a_whole_works() -> None:
    now = datetime.now(timezone.utc).timestamp()
    clocks = AreaClocks(OPEN_WATERS, now)
    for name, (south, west, north, east) in OPEN_WATERS.areas.items():
        if name not in ("Taiwan Strait", "Suez Canal"):
            clocks.message((south + north) / 2, (west + east) / 2, "1", now)
    room = await _room(_quiet_store(**{RECORD_KEY: clocks.record().model_dump_json()}))
    assert room["not_read"] == [] and room["also_not_read"][1:] == ["live ship positions (Suez Canal, Taiwan Strait not heard)"]


@pytest.mark.asyncio
async def test_an_empty_cache_is_named_not_calm() -> None:
    room = await _room({})
    # The last three were left out until 25 Dec 2026, when all three were dead and the page named nothing.
    assert room["not_read"] == ["outage, jamming and disaster feeds", "market volatility", "ship traffic summary", "live ship positions",
                                "conflict news", "warnings to ships"]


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
    # Not "ship traffic": the waters themselves were counted, only the summary the crisis playbooks read is old.
    assert room["not_read"] == ["ship traffic summary"]


@pytest.mark.asyncio
async def test_no_water_counted_is_no_ship_traffic(waters: List[PlaceCard]) -> None:
    waters.clear()
    room = await _room(_quiet_store())
    assert room["not_read"] == ["ship traffic"] and room["ship_traffic_to"] is None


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


@pytest.mark.asyncio
async def test_an_almost_empty_strait_is_never_calm(waters: List[PlaceCard]) -> None:
    """25 Dec 2026: Home said calm with Hormuz at 4% of normal, because the playbooks compare it with its own last 30 days."""
    waters[0] = _card("hormuz", 0.04)
    room = await _room(_quiet_store())
    assert waters[0].verdict == "unclear"                       # one count alone cannot show a strait is closed
    assert room["executive_digest"]["threat_posture"] == "ELEVATED"
    assert [(p["key"], p["verdict"], p["level"]) for p in room["places"]] == [("hormuz", "unclear", 0.04)]
    # The playbooks feed stock pages and scores, so they are left as they were.
    assert room["playbooks"]["active_count"] == 0 and room["executive_digest"]["active_crisis_count"] == 0


@pytest.mark.asyncio
async def test_a_warning_already_higher_is_not_lowered(waters: List[PlaceCard], monkeypatch: pytest.MonkeyPatch) -> None:
    waters[0] = _card("hormuz", 0.5)
    assert (await _room(_quiet_store()))["executive_digest"]["threat_posture"] == "GUARDED"
    digest = {"threat_posture": "CRITICAL", "active_crisis_count": 2}
    monkeypatch.setattr(intel_hub.ui, "synthesize_intelligence_digest", lambda **_: dict(digest))
    assert (await _room(_quiet_store()))["executive_digest"] == digest


@pytest.mark.asyncio
async def test_dead_ship_feed_and_refusing_news_are_named() -> None:
    last = datetime(2025, 12, 23, 7, 56, tzinfo=timezone.utc)
    room = await _room(_quiet_store(**{
        "sentinel:heartbeat:collector-ais": {"ts": _ago(0), "metadata": {"feed_silent_seconds": 200_000}},
        "sentinel:feed_window:collector-ais": {"delivering_since": last.timestamp() - 60, "last_message_at": last.timestamp()},
        FEED_STATUS_KEY: {"gdelt": {"state": "failing"}, "nga_warnings": {"state": "ok"}},
    }))
    assert room["not_read"] == ["live ship positions (none since 23 Dec)", "conflict news"]
    assert set(room["data_health"]["missing_sources"]) >= {"ship_positions", "gdelt"}


class _ShipDays:
    """Stored positions by day: a working feed, the morning it stopped, then a stray message."""

    async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if "count(*) AS n FROM vessel_positions" not in sql:
            return []
        return [{"day": date(2025, 12, day), "n": n} for day, n in ((21, 9000), (22, 9400), (23, 3100), (26, 2))]


@pytest.mark.asyncio
async def test_a_stray_message_does_not_move_the_day_the_ship_feed_stopped() -> None:
    stray = datetime(2025, 12, 26, 9, 20, tzinfo=timezone.utc).timestamp()
    store = {"sentinel:heartbeat:collector-ais": {"ts": _ago(0), "metadata": {"feed_silent_seconds": 20_000}},
             "sentinel:feed_window:collector-ais": {"delivering_since": stray, "last_message_at": stray}}
    assert await intel_hub._ship_feed_not_read(_ShipDays(), _Redis(store)) == "live ship positions (almost none since 23 Dec)"
    assert await intel_hub._ship_feed_not_read(None, _Redis(store)) == "live ship positions (none since 26 Dec)"


@pytest.mark.asyncio
async def test_ship_traffic_is_dated_by_the_newest_day_counted(waters: List[PlaceCard]) -> None:
    newest = date.today() - timedelta(days=3)
    waters[1] = _card(waters[1].key, 0.95, newest=newest)
    assert (await _room(_quiet_store()))["ship_traffic_to"] == newest.isoformat()


@pytest.mark.asyncio
async def test_each_water_carries_the_day_its_own_count_ends(waters: List[PlaceCard]) -> None:
    days = [date.today() - timedelta(days=n) for n in (1, 6)]
    waters[0], waters[1] = _card(waters[0].key, 0.04, newest=days[0]), _card(waters[1].key, 0.58, newest=days[1])
    places = {p["key"]: p["counted_to"] for p in (await _room(_quiet_store()))["places"]}
    assert places == {waters[0].key: days[0].isoformat(), waters[1].key: days[1].isoformat()}


@pytest.mark.asyncio
async def test_waters_that_were_not_counted_are_named(waters: List[PlaceCard]) -> None:
    waters[0] = waters[0].model_copy(update={"counts": [], "verdict": "unclear", "attacks_7d": None})
    room = await _room(_quiet_store())
    assert room["not_read"] == ["ship traffic at Strait of Hormuz", "attacks on ships"]
    assert room["executive_digest"]["threat_posture"] == "CALM"   # unread is named, which already stops the page saying calm
