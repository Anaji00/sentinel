"""The place pages end to end over a fake store: every reading fits the page's model, and a table that fails leaves only its own panel unread."""
from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List

import pytest

pytest.importorskip("fastapi")

from services.api_gateway.routes import places as route  # noqa: E402
from shared.utils import sensitive_places as sp  # noqa: E402
from shared.utils import ship_incidents as si  # noqa: E402
from shared.utils.conflict_zones import NAV_WARNINGS_KEY  # noqa: E402
from shared.utils.military_aircraft import SNAPSHOT_KEY, MilitarySnapshot, from_parsed  # noqa: E402
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY  # noqa: E402

NOW = datetime.now(timezone.utc)
TODAY = NOW.date()


class _Store:
    """Answers the page's queries with rows as the database client returns them: timestamps as text, dates as dates."""

    def __init__(self, broken: str = "", empty: bool = False) -> None:
        self.broken, self.empty = broken, empty

    async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
        if self.broken and self.broken in sql:
            raise RuntimeError(f"relation {self.broken} does not exist")
        if "max(" in sql:
            return [{"at": None if self.empty else (NOW - timedelta(minutes=5)).isoformat()}]
        if self.empty:
            return []
        if "portwatch_daily" in sql:
            before = [{"obs_date": date(2025, 2, 28) + timedelta(days=i), "n_total": 90} for i in range(365)]
            return before + [{"obs_date": TODAY - timedelta(days=5 + i), "n_total": 4} for i in range(7)]
        if "alt_series" in sql:
            return [{"series": s, "obs_date": TODAY - timedelta(days=1 + i), "value": 14.0} for s in args[1] for i in range(7)]
        if "ship_incidents" in sql:
            row = dict(kind="Attack", occurred_at=(NOW - timedelta(days=1)).isoformat(), vessel_type="Tanker", place="Strait of Hormuz", fire=True,
                       sunk=False, abandoned=False, casualty=False, report="Struck.")
            return [dict(row, incident_id="UKMTO-1/2026", lat=26.4, lon=56.5), dict(row, incident_id="UKMTO-2/2026", lat=12.6, lon=43.3)]
        if "easa_czibs" in sql:
            row = dict(czib_id="1", title="Airspace of Iran", link="https://x", country="Iran", valid_until=TODAY)
            return [dict(row, zone_ids=["gulf_hormuz"]), dict(row, zone_ids=["ukraine"])]
        if "plant_heat" in sql:
            return [{"plant": "ras_laffan", "day": date(2026, 12, 29), "lit": 27, "pictured": True}]
        if "eia_weekly" in sql:
            return [{"week_ending": date(2026, 12, 21), "value": 4.2}]
        if "macro_daily_bars" in sql:
            return [{"day": date(2026, 12, 24), "close": 100.0}]
        if "vessel_positions" in sql:
            return [{"bucket": NOW.isoformat(), "mmsi": str(i), "lat": 25.0, "lon": 55.0, "vessel_type": t} for i, t in enumerate(["Tanker", None])]
        raise AssertionError(sql)


class _Redis:
    def __init__(self, held: Dict[str, str]) -> None:
        self.held = held

    async def get(self, key: str) -> Any:
        return self.held.get(key)


def _full() -> _Redis:
    ok = {"state": "ok", "last_ok_at": NOW.isoformat()}
    cell = {"h3_index": "x", "lat": 26.5, "lon": 56.4, "tier": "red", "good_aircraft": 2, "bad_aircraft": 9, "bad_pct": 81.8}
    outage = {"entity_type": "country", "entity_code": "IR", "entity_name": "Iran", "level": "critical", "drop_pct": 70.0, "started_at": NOW.isoformat()}
    feeds = {"feeds": {"gpsjam": ok, "ioda": ok}, "gpsjam": {"date": TODAY.isoformat(), "elevated_hexes": [cell]}, "ioda_outages": [outage]}
    fix = {"icao24": "ae1", "latitude": 25.0, "longitude": 55.0, "on_ground": False, "time_position": NOW.timestamp()}
    plane = from_parsed(fix, role="tanker", operator="USAF", type_name="", circling=False, read_at=NOW)
    warning = {"id": "HYDROPAC 1/26", "centroid": [24.9, 56.5], "zone_id": "gulf_hormuz", "text": "SECURITY INCIDENT."}
    return _Redis({OSINT_FEEDS_REDIS_KEY: json.dumps(feeds), SNAPSHOT_KEY: MilitarySnapshot(read_at=NOW, aircraft=[plane]).model_dump_json(),
                   NAV_WARNINGS_KEY: json.dumps({"updated_at": NOW.isoformat(), "warnings": [warning]})})


PANELS = ("attacks", "aircraft", "jamming", "airspace", "sea_warnings", "blackouts")


def test_the_hormuz_page_holds_every_source() -> None:
    page = asyncio.run(route._page(_Store(), _full(), sp.PLACES["hormuz"]))
    route.PlacePage.model_validate(page)
    assert (page["verdict"], page["attacks_7d"]) == ("restricted", 1)
    assert all(page[p]["read"] and len(page[p]["items"]) == 1 for p in PANELS), {p: page[p] for p in PANELS}
    assert page["prices"]["gasoline"] and page["prices"]["oil"] and set(page["history"]) == {"portwatch", "tracker"}


def test_plant_heat_joins_the_frozen_passes_and_the_new_ones() -> None:
    laffan, asaluyeh = asyncio.run(route._page(_Store(), _full(), sp.PLACES["hormuz"]))["plants"]["items"]
    assert (laffan["steady"], laffan["before"], laffan["picture_day"]) == (34, 33.1, "2026-12-29")
    assert laffan["days"][-1] == {"day": "2026-12-29", "lit": 27} and {"day": "2026-03-14", "lit": 13} in laffan["days"]
    assert asaluyeh["days"][-1]["day"] == "2026-12-24" and asaluyeh["picture_day"] is None
    assert not asyncio.run(route._page(_Store(empty=True), _Redis({}), sp.PLACES["hormuz"]))["plants"]["read"]


def test_with_nothing_stored_every_panel_is_unread_and_the_verdict_unclear() -> None:
    page = asyncio.run(route._page(_Store(empty=True), _Redis({}), sp.PLACES["hormuz"]))
    assert page["verdict"] == "unclear" and page["attacks_7d"] is None
    assert not any(page[p]["read"] for p in PANELS)


def test_a_table_that_fails_leaves_only_its_own_panel_unread() -> None:
    page = asyncio.run(route._page(_Store(broken="ship_incidents"), _full(), sp.PLACES["hormuz"]))
    assert not page["attacks"]["read"] and page["attacks_7d"] is None and "Attack reports: not read." in page["reasons"]
    assert page["airspace"]["read"] and page["jamming"]["read"]


def test_a_place_without_attack_reports_says_so_instead_of_none() -> None:
    page = asyncio.run(route._page(_Store(), _full(), sp.PLACES["taiwan"]))
    assert page["attacks"] is None and page["attacks_7d"] is None and page["prices"] is None


def test_the_list_the_map_and_the_replay_fit_their_models() -> None:
    cards = asyncio.run(route._list(_Store()))
    assert [c["key"] for c in cards] == list(sp.PLACES)
    shown = asyncio.run(route._map(_Store(), _full()))
    assert len(shown["attacks"]["items"]) == 2 and len(shown["airspace"]["items"]) == 2
    replay = asyncio.run(route._replay(_Store(), sp.PLACES["hormuz"], 7))
    assert replay["ships"] == 2 and [s[2] for s in replay["frames"][0]["ships"]] == [1.0, 0.0]
    assert not asyncio.run(route._replay(_Store(empty=True), sp.PLACES["hormuz"], 7))["read"]


def test_attack_reports_older_than_the_collector_s_pace_are_unread() -> None:
    late = _Store()
    now = NOW + route.REPORT_MAX_AGE + timedelta(minutes=10)
    assert not asyncio.run(route._attacks(late, now)).read
    assert asyncio.run(route._attacks(late, NOW)).credit == si.INCIDENT_CREDIT
