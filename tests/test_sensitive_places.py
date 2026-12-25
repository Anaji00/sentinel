"""The verdict rules for the pages about sensitive places, the fixed reference behind them, and sources that say when they were not read."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.utils import place_layers as layers
from shared.utils import sensitive_places as sp
from shared.utils.conflict_zones import ZONES
from shared.utils.ship_areas import BY_KEY
from shared.utils.military_aircraft import MAX_AGE_SEC, MilitaryAircraft, MilitarySnapshot, from_parsed

ROOT = Path(__file__).resolve().parents[1]
TODAY = date(2026, 12, 25)
NOW = datetime(2026, 12, 25, 18, tzinfo=timezone.utc)
HORMUZ = sp.PLACES["hormuz"]


def _daily(value: float, newest: date, days: int = 7) -> dict:
    return {newest - timedelta(days=i): value for i in range(days)}


def _count(source: str, per_day: float, newest: date = TODAY - timedelta(days=1), normal: float = 90.0) -> sp.Count:
    return sp.count_traffic(source, _daily(per_day, newest), TODAY, normal)


def test_hormuz_at_three_ships_a_day_is_never_normal() -> None:
    """The fault this replaces: against its own last 30 days, a strait that has been empty for a month reads as normal."""
    normal = {date(2025, 2, 28) + timedelta(days=i): 90.0 for i in range(365)}
    empty = {date(2026, 11, 1) + timedelta(days=i): 3.0 for i in range(50)}
    held = {**normal, **empty}
    count = sp.count_traffic(sp.PORTWATCH, held, TODAY, sp.normal_per_day(held, HORMUZ.normal))
    assert count.normal_per_day == 90.0 and count.per_day == 3.0 and count.ratio == pytest.approx(1 / 30)
    assert count.fresh and sp.band(count.ratio) == "closed"


def test_the_highest_count_decides_because_a_count_can_only_miss_ships() -> None:
    judged = sp.judge(HORMUZ, [_count(sp.PORTWATCH, 3.7), _count(sp.TRACKER, 28)], 4)
    assert judged.verdict == "restricted" and "69% below normal" in judged.headline
    assert any("4% of normal" in r for r in judged.reasons) and any("31% of normal" in r for r in judged.reasons)


def test_one_low_count_alone_never_closes_a_strait_and_two_do() -> None:
    assert sp.judge(HORMUZ, [_count(sp.PORTWATCH, 3.7)], None).verdict == "unclear"
    assert sp.judge(HORMUZ, [_count(sp.PORTWATCH, 3.7), _count(sp.TRACKER, 5)], 0).verdict == "closed"


def test_counts_that_disagree_completely_are_unclear() -> None:
    assert sp.judge(HORMUZ, [_count(sp.PORTWATCH, 3), _count(sp.TRACKER, 80)], 0).verdict == "unclear"


def test_normal_traffic_is_open_unless_a_ship_was_attacked_this_week() -> None:
    counts = [_count(sp.PORTWATCH, 80), _count(sp.TRACKER, 85)]
    assert sp.judge(HORMUZ, counts, 0).verdict == "open"
    hit = sp.judge(HORMUZ, counts, 1)
    assert hit.verdict == "restricted" and "1 attack was reported" in hit.headline
    unread = sp.judge(HORMUZ, counts, None)
    assert "Attack reports: not read." in unread.reasons


@pytest.mark.parametrize("counts", [[], [_count(sp.PORTWATCH, 80, newest=TODAY - timedelta(days=30))], [sp.count_traffic(sp.PORTWATCH, {}, TODAY, 90.0)]])
def test_no_fresh_count_is_unclear_not_open(counts: list) -> None:
    assert sp.judge(HORMUZ, counts, 0).verdict == "unclear"


def test_a_count_with_no_normal_to_compare_is_not_used() -> None:
    short = {date(2026, 1, 1) + timedelta(days=i): 90.0 for i in range(20)}
    assert sp.normal_per_day(short, HORMUZ.normal) is None
    assert sp.judge(HORMUZ, [sp.count_traffic(sp.PORTWATCH, _daily(90, TODAY), TODAY, None)], 0).verdict == "unclear"


def test_every_place_is_complete() -> None:
    zones = {z.zone_id for z in ZONES}
    for key, place in sp.PLACES.items():
        assert key == place.key and set(place.zone_ids) <= zones and place.countries and set(place.ship_areas) <= set(BY_KEY)
        assert place.normal.end < TODAY and all(sp.inside(place.box, x.lat, x.lon) for x in place.labels), key
        assert (ROOT / f"frontend/public/places/{key}.json").exists(), "the page draws this coast"


def test_a_strait_without_a_level_is_not_worded_as_normal() -> None:
    rows = sp.with_levels([{"chokepoint": "strait_of_hormuz"}, {"chokepoint": "panama_canal"}], {"hormuz": _count(sp.PORTWATCH, 3.6)})
    assert rows[0]["level"] == pytest.approx(0.04) and rows[0]["place"] == "hormuz"
    assert rows[1]["level"] is None and rows[1]["place"] is None
    assert sp.with_levels([{"chokepoint": "suez_canal"}], {})[0]["level"] is None


# -- snapshots ----------------------------------------------------------------

def _feeds(state: str = "ok", at: datetime = NOW, **blocks: object) -> dict:
    status = {"state": state, "last_ok_at": at.isoformat()}
    return {"feeds": {"gpsjam": status, "ioda": status}, **blocks}


CELL = {"h3_index": "842d0d7ffffffff", "lat": 26.5, "lon": 56.4, "tier": "red", "good_aircraft": 2, "bad_aircraft": 9, "bad_pct": 81.8}


def test_jamming_inside_a_place_and_a_failed_feed_is_not_read() -> None:
    far = {**CELL, "h3_index": "x", "lat": 55.0}
    block = {"date": "2026-12-24", "elevated_hexes": [CELL, far, {**CELL, "lat": None}]}
    got = layers.jamming(_feeds(gpsjam=block), NOW, HORMUZ.box)
    assert got.read and [c.h3_index for c in got.items] == [CELL["h3_index"]]
    assert not layers.jamming(_feeds("failing", gpsjam=block), NOW).read
    assert not layers.jamming({"gpsjam": block}, NOW).read                       # a snapshot from before the feeds carried a status
    assert not layers.jamming(_feeds(gpsjam={**block, "date": "2026-12-01"}), NOW).read
    assert not layers.jamming(None, NOW).read
    assert not layers.jamming(_feeds(gpsjam={"date": "2026-12-24", "elevated_hexes": [{**CELL, "lat": None}]}), NOW).read


def test_sea_warnings_about_danger_are_listed_and_the_rest_counted() -> None:
    def warning(n: int, text: str, centroid: object = (24.88, 56.55), zone: object = None) -> dict:
        return {"id": f"HYDROPAC {n}/26", "centroid": centroid, "zone_id": zone, "text": text, "issued": "251200Z DEC 26"}
    held = {"updated_at": NOW.isoformat(), "warnings": [
        warning(1, "GULF OF OMAN. SECURITY INCIDENT INVOLVING M/V AL TARF."), warning(2, "LIGHT UNLIT."), warning(3, "MISSILES.", (0.0, 0.0)),
        warning(4, "GNSS INTERFERENCE.", (0.0, 0.0), HORMUZ.zone_ids[0]), warning(5, "MISSILES.", None)]}
    got = layers.sea_warnings(held, NOW, HORMUZ.box, HORMUZ.zone_ids)
    assert [w.warning_id for w in got.items] == ["HYDROPAC 1/26", "HYDROPAC 4/26"] and got.note.startswith("1 more")
    assert not layers.sea_warnings(held, NOW + timedelta(hours=5), HORMUZ.box, HORMUZ.zone_ids).read
    assert not layers.sea_warnings(None, NOW, HORMUZ.box, HORMUZ.zone_ids).read


def test_blackouts_keep_the_worst_reading_of_each_country() -> None:
    row = {"entity_type": "country", "entity_code": "IR", "entity_name": "Iran", "level": "warning", "drop_pct": 30.0,
           "occurred_at": "2026-12-25T10:00:00+00:00", "started_at": "2026-12-25T06:00:00+00:00"}
    feeds = _feeds(ioda_outages=[row, {**row, "level": "critical", "drop_pct": 80.0}, {**row, "entity_code": "CU", "entity_name": "Cuba"}])
    got = layers.blackouts(feeds, NOW, HORMUZ.countries)
    assert got.read and [(b.country, b.drop_pct) for b in got.items] == [("Iran", 80.0)] and got.items[0].since.hour == 6
    assert len(layers.blackouts(feeds, NOW).items) == 2
    assert not layers.blackouts(_feeds("failing", ioda_outages=[]), NOW).read
    assert not layers.blackouts(_feeds(at=NOW - timedelta(hours=9), ioda_outages=[]), NOW).read


def test_military_aircraft_on_the_ground_or_from_an_old_read_are_not_shown() -> None:
    fix = {"icao24": "ae0101", "callsign": "PEARL71", "icao_type": "K35R", "latitude": 25.0, "longitude": 55.0, "baro_altitude": 7924.8,
           "velocity": 200.0, "true_track": 90.4, "on_ground": False, "time_position": NOW.timestamp()}
    plane = from_parsed(fix, role="tanker", operator="USAF", type_name="", circling=True, read_at=NOW)
    assert isinstance(plane, MilitaryAircraft)
    assert (plane.role, plane.altitude_ft, plane.speed_kn, plane.track_deg, plane.circling) == ("Refuelling tanker", 26000, 389, 90, True)
    assert from_parsed({**fix, "on_ground": True}, role="", operator="", type_name="", circling=False, read_at=NOW) is None
    snapshot = MilitarySnapshot(read_at=NOW, aircraft=[plane])
    assert len(layers.military(snapshot, NOW, HORMUZ.box).items) == 1
    assert layers.military(snapshot, NOW, sp.PLACES["taiwan"].box).items == []
    late = layers.military(snapshot, NOW + timedelta(seconds=MAX_AGE_SEC + 1))
    assert not late.read and late.items == []
    assert not layers.military(None, NOW).read


def test_weekly_means_leave_out_a_week_with_holes() -> None:
    daily = {**_daily(10, TODAY), **_daily(20, TODAY - timedelta(days=7), days=3)}
    assert layers.weekly(daily) == [{"week_ending": "2026-12-25", "per_day": 10.0}]
    assert layers.weekly({}) == []
