"""Which ship a hull could be, which marks a ship gets, and what the ship collector stores."""
import asyncio
import importlib.util
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "collector-ships"))

import ship_images  # noqa: E402
import ship_sources  # noqa: E402
from ship_store import Found, Ship, ShipStore  # noqa: E402

from shared.utils import ship_identity as si  # noqa: E402
from shared.utils.radar_passes import RadarPass, passes_from  # noqa: E402
from shared.utils.ship_areas import AREAS, BY_KEY, area_of  # noqa: E402
from shared.utils.ship_detect import Hull  # noqa: E402

T = datetime(2026, 12, 25, 7, 2, tzinfo=timezone.utc)


def _hull(lat, lon, length, axis, heading=None):
    return si.Seen(lat, lon, length, 40.0, axis, heading)


def test_numbers_are_checked_before_they_name_a_ship():
    assert si.clean_imo("IMO 9187629") == "9187629" and si.clean_imo("9187620") is None and si.clean_imo("0") is None
    assert si.clean_mmsi(538001111) == "538001111"
    assert si.clean_mmsi("002470001") is None and si.clean_mmsi("111232511") is None and si.clean_mmsi(None) is None
    assert si.ship_key("9187629", "538001111", "5") == "IMO:9187629"
    assert si.ship_key(None, "538001111", "5") == "MMSI:538001111" and si.ship_key(None, None, "5") == "TRK:5" and si.ship_key(None, None) is None


def test_the_two_ships_named_by_hand_on_25_december_are_named_by_the_rule():
    """JW LIBERTY and LUCIA lay about 5 km further along their course than the tracker said."""
    hulls = [_hull(26.5054, 56.0221, 210, 63), _hull(26.4092, 55.857, 130, 43)]
    ships = [si.Report("JW", T, 26.528, 56.071, 12, 243, 190), si.Report("LUCIA", T, 26.441, 55.896, 11, 228, 121)]
    named = si.name_hulls(hulls, ships, T)
    assert [(verdict, row[0].ship_key) for verdict, row in named] == [("one", "JW"), ("one", "LUCIA")]


def test_two_hulls_that_fit_one_ship_are_a_shortlist_not_a_name():
    hulls = [_hull(26.50, 56.03, 200, 63), _hull(26.51, 56.03, 205, 63)]
    verdicts = [v for v, _ in si.name_hulls(hulls, [si.Report("A", T, 26.528, 56.071, 12, 243, 190)], T)]
    assert "one" not in verdicts and "shortlist" in verdicts


@pytest.mark.parametrize("ship", [
    si.Report("too short", T, 26.50, 56.02, 0, None, 90),
    si.Report("too far", T, 26.70, 56.40, 0, None, 200),
    si.Report("too old", T - timedelta(hours=3), 26.50, 56.02, 12, 243, 200),
    si.Report("going the other way", T, 26.505, 56.022, 12, 63, 200),
    si.Report("across the hull", T, 26.505, 56.022, 12, 333, 200),
])
def test_a_ship_that_cannot_be_the_hull_is_no_candidate(ship):
    assert si.name_hulls([_hull(26.5054, 56.0221, 210, 63, 243)], [ship], T) == [("unknown", [])]


def test_an_anchored_ship_keeps_its_label_and_a_different_ship_does_not_take_it():
    known = [si.Known("FJ-0001", T - timedelta(days=2), 25.2, 56.5, 330), si.Known("FJ-0002", T - timedelta(days=2), 25.202, 56.5, 180)]
    hulls = [_hull(25.2015, 56.501, 325, 10), _hull(25.2, 56.5, 120, 10), _hull(25.5, 56.5, 330, 10)]
    assert si.give_labels(hulls, known, T) == ["FJ-0001", None, None]
    assert si.give_labels(hulls[:1], known, T + timedelta(days=30)) == [None]


def test_a_ship_anchored_near_a_structure_does_not_take_its_label():
    near, at_it = _hull(29.2289, 50.29, 325, 10), _hull(29.2264, 50.29, 325, 10)      # 280 m and 4 m away
    ship, jetty = (si.Known("KH-0001", T - timedelta(days=2), 29.22636, 50.29, 330, fixed) for fixed in (False, True))
    assert si.give_labels([near], [ship], T) == ["KH-0001"]
    assert si.give_labels([near], [jetty], T) == [None]
    assert si.give_labels([at_it], [jetty], T) == ["KH-0001"]


def test_a_jetty_is_told_from_a_ship_by_never_moving():
    jetty = [(T + timedelta(days=5 * i), 29.23 + i * 1e-5, 50.29, 300 + 5 * (i % 2), 40 + i) for i in range(4)]
    assert si.looks_fixed(jetty)
    assert not si.looks_fixed(jetty[:3])
    swung = jetty[:3] + [(T + timedelta(days=20), 29.232, 50.29, 300, 40)]
    turned = jetty[:3] + [(T + timedelta(days=20), 29.23, 50.29, 300, 100)]
    assert not si.looks_fixed(swung) and not si.looks_fixed(turned)


def test_went_quiet_needs_neighbours_that_kept_reporting():
    silent = si.Report("S", T - timedelta(hours=10), 26.5, 56.2, 11, 90)
    fresh = [si.Report(f"N{i}", T, 26.5, 56.2 + i / 50, 8, 90) for i in range(5)]
    assert si.went_quiet([silent, *fresh], T) == {"S": 5}
    assert si.went_quiet([silent, *fresh[:4]], T) == {}
    assert si.went_quiet([si.Report("moored", T - timedelta(hours=10), 26.5, 56.2, 0), *fresh], T) == {}


def test_a_reused_radio_number_does_not_sanction_a_ship_whose_hull_number_is_known():
    index = {"imo": {"9187629": "whales diamond"}, "mmsi": {"470132000": "whales diamond"}}
    assert "WHALES DIAMOND" in si.sanction_reason("9187629", "538001111", index)
    assert si.sanction_reason("9074729", "470132000", index) is None
    assert "hull number is not known" in si.sanction_reason(None, "470132000", index)
    assert si.sanction_reason(None, None, index) is None


def test_a_listing_without_a_number_marks_nobody():
    row = {"type": "VESSEL", "caption": "ABC", "imo": "IMO9187629", "mmsi": "538001111;1", "risk": "sanction", "datasets": "eu_fsf;gb_fcdo", "url": "u"}
    assert si.listing(row) == ("9187629", ["538001111"], "ABC: sanction. Lists: eu_fsf, gb_fcdo.", "u")
    assert si.listing({**row, "imo": "", "mmsi": ""}) is None and si.listing({**row, "risk": ""}) is None


# -- The public tracker -------------------------------------------------------

def _listed(i, name, number=None, **more):
    return {"mmsi": i, "ais_mmsi": number, "name": name, "latitude": 26.5, "longitude": 56.3, "timestamp": T.isoformat(), "speed": 5, "course": 90,
            "length": 0, **more}


def test_the_tracker_list_skips_what_it_cannot_read_and_what_is_dated_ahead():
    rows = [_listed(1, "A"), _listed(2, "B", latitude=None), _listed(3, "C", timestamp=(T + timedelta(hours=2)).isoformat()), "x"]
    assert [t.name for t in ship_sources.read_tracker(rows, T)] == ["A"]
    assert ship_sources.read_tracker({"error": "busy"}, T) == []


def test_the_site_number_is_never_taken_for_a_radio_number():
    listed = ship_sources.read_tracker([_listed(470113000, "A"), _listed(2, "B", "538001111"), _listed(3, "C", "538002222")], T)
    ships, doubled = ship_sources.tracker_ships(listed, {"538002222": "9187629"})
    assert [s.key for s in ships] == ["TRK:470113000", "MMSI:538001111", "IMO:9187629"] and not doubled
    assert ships[0].mmsi is None and ships[0].length_m is None


def test_two_ships_on_one_radio_number_are_kept_apart():
    listed = ship_sources.read_tracker([_listed(4, "TWIN A", "538003333"), _listed(5, "TWIN B", "538003333")], T)
    ships, doubled = ship_sources.tracker_ships(listed, {"538003333": "9187629"})
    assert {s.key for s in ships} == {"TRK:4", "TRK:5"} and list(doubled) == ["538003333"] and all(s.imo is None for s in ships)


class _Db:
    def __init__(self, *answers):
        self.answers, self.writes, self.asked = list(answers), [], []

    async def query(self, sql, *params):
        self.asked.append((sql, params))
        return self.answers.pop(0)

    async def execute_together(self, writes):
        self.writes += writes


def test_a_missing_sanctions_list_leaves_the_marks_alone():
    class _Redis:
        async def get(self, _key):
            return None

    db = _Db()
    sources = ship_sources.ShipSources(db, _Redis(), ShipStore(db))
    assert asyncio.run(sources.mark_sanctioned()) == 0 and db.asked == [] and db.writes == []


def test_a_mark_that_no_longer_holds_is_ended_not_deleted():
    db = _Db([{"ship_key": "IMO:1"}])
    assert asyncio.run(ShipStore(db).set_marks("went_quiet", "tracker", {"IMO:2": ("why", None)})) == (1, 1)
    assert "ended_at = NOW()" in db.writes[1][0] and db.writes[1][1] == [("IMO:1", "went_quiet", "tracker")]
    assert not any("DELETE" in sql for sql, _ in db.writes)


def test_a_report_is_kept_only_when_the_ship_moved_or_hours_passed():
    def kept(minutes, lat):
        db = _Db([{"ship_key": "K", "seen_at": T.isoformat(), "lat": 26.5, "lon": 56.3}])
        return asyncio.run(ShipStore(db).save_ships([Ship("K", at=T + timedelta(minutes=minutes), lat=lat, lon=56.3, source="tracker")]))

    assert kept(30, 26.5) == 0 and kept(30, 26.53) == 1 and kept(240, 26.5) == 1 and kept(0, 26.53) == 0


# -- Areas, scenes and passes -------------------------------------------------

def test_areas_are_distinct_and_the_strait_is_inside_hormuz():
    assert len({a.prefix for a in AREAS}) == len(AREAS) == len(BY_KEY)
    assert area_of(26.5, 56.3) == "hormuz" and area_of(29.23, 50.3) == "kharg" and area_of(12.6, 43.35) == "bab_el_mandeb"
    assert area_of(0, 0) is None and area_of(None, 5) is None
    assert all(a.box[0] < a.box[2] and a.box[1] < a.box[3] and a.tiles for a in AREAS)


def test_radar_requests_stay_inside_the_size_limit_and_the_monthly_allowance():
    for a in AREAS:
        grids = ship_images.radar_grids(a)
        assert grids and all(0 < g.rows <= 2500 and 0 < g.cols <= 2500 for g in grids)
    first = sum(ship_images.radar_units(a) for a in AREAS if a.priority == 1)
    assert first * 16 < 8000                     # about sixteen passes a month over each first-priority area


def test_the_taiwan_strait_stops_first_and_hormuz_last_when_the_radar_allowance_runs_low():
    spec = importlib.util.spec_from_file_location("ship_collector_main", ROOT / "services" / "collector-ships" / "main.py")
    assert spec and spec.loader
    collector = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(collector)

    class _Raw:
        def __init__(self, used):
            self.used = used

        async def get(self, _key):
            return str(self.used)

        async def incrbyfloat(self, _key, cost):
            self.used += cost

        async def expire(self, *_):
            return True

    def read_at(used):
        raw = _Raw(used)
        watch = collector.ShipWatch(None, None, raw, None)
        read = {a.key for a in AREAS if asyncio.run(watch.afford(a))}
        assert raw.used == pytest.approx(used + sum(ship_images.radar_units(BY_KEY[k]) for k in read))
        return read

    taiwan = {a.key for a in AREAS if a.key.startswith("taiwan_")}
    main_areas = {"hormuz", "fujairah", "kharg", "bab_el_mandeb"}
    assert len(taiwan) == 3 and read_at(0) == set(BY_KEY)
    assert read_at(4100) == set(BY_KEY)                # a usual month with the strait in it ends below this
    assert read_at(4600) == set(BY_KEY) - taiwan
    assert read_at(5100) == main_areas and read_at(8000) == set()
    first = sum(ship_images.radar_units(BY_KEY[k]) for k in main_areas)
    assert first * 16 < collector.RADAR_UNITS[1] - collector.RADAR_UNITS[2]   # what the others can never take is a full month of Hormuz


def test_slices_of_one_flyover_are_one_pass():
    def f(second, name):
        return {"id": name, "properties": {"datetime": (T + timedelta(seconds=second)).isoformat().replace("+00:00", "Z")}}

    got = passes_from([f(25, "b"), f(0, "a"), f(86400, "c"), {"id": "broken"}])
    assert got == [RadarPass("S1_20261225T070200", T, T + timedelta(seconds=25)),
                   RadarPass("S1_20261226T070200", T + timedelta(days=1), T + timedelta(days=1))]


def test_the_scene_list_keeps_this_square_and_the_asked_days(monkeypatch):
    page = "".join(f"<Prefix>sentinel-s2-l2a-cogs/40/R/DQ/2026/12/{s}/</Prefix>" for s in (
        "S2A_40RDQ_20261225_0_L2A", "S2C_40RDQ_20261223_0_L2A", "S2C_40RDQ_20261201_0_L2A"))
    asked = []

    async def get(_session, url, first=None, size=None):
        asked.append(url)
        return page.encode()

    monkeypatch.setattr(ship_images, "_get", get)
    got = asyncio.run(ship_images.list_photos(None, "40RDQ", date(2026, 12, 20), date(2026, 12, 25)))
    assert [s.scene for s in got] == ["S2C_40RDQ_20261223_0_L2A", "S2A_40RDQ_20261225_0_L2A"]
    assert "/40/R/DQ/2026/12/" in asked[0] and len(asked) == 1


def test_the_ship_collector_publishes_nothing_and_raises_no_alert():
    for path in (ROOT / "services" / "collector-ships").glob("*.py"):
        source = path.read_text(encoding="utf-8")
        assert "SentinelProducer" not in source and "Topics." not in source, path.name
    readers = [p for d in ("services/correlation", "services/alert_manager", "services/agents", "services/reasoning", "services/pattern-runner")
               for p in (ROOT / d).rglob("*.py") if "ship_passes" in p.read_text(encoding="utf-8", errors="replace")]
    assert readers == []


def test_measuring_a_stored_pass_again_renames_nothing_and_hands_back_what_was_missing():
    def found(lat, length):
        return Found(Hull(1, 1, length, 60, 0, 9), lat, 56.0, b"")

    stored = [{"id": i, "lat": lat, "lon": 56.0, "length_m": length, "label": f"HZ-000{i}"}
              for i, lat, length in ((1, 26.1, 506.0), (2, 26.2, 150.0), (3, 26.3, 300.0), (4, 26.4, 489.0))]
    new, island = [found(26.10001, 390.0), found(26.2, 100.0), found(26.5, 200.0)], [(26.4, 56.0)]
    db = _Db(stored, stored)
    looked, missing, built = asyncio.run(ShipStore(db).remeasure_pass("S1", "hormuz", new, island, apply=False))
    assert db.writes == [] and missing == [new[2]] and built == [4]
    assert [looked[k] for k in ("ships_before", "ships", "structures", "large_before", "large", "longest")] == [4, 4, 1, 4, 3, 390.0]
    assert asyncio.run(ShipStore(db).remeasure_pass("S1", "hormuz", new, island, apply=True)) == (looked, missing, built)
    # The third ship was not found again and keeps its length.
    assert db.writes[0][1] == [(1, 390.0, 60), (2, 100.0, 60)] and db.writes[1][1] == [("HZ-0004", "hormuz")]
    assert all(sql.lstrip().startswith("UPDATE") for sql, _ in db.writes)


def test_a_pass_is_put_aside_once_and_undo_deletes_only_what_was_added():
    class Db(_Db):
        async def execute(self, sql, *params):
            self.asked.append((sql, params))

    db = Db()
    asyncio.run(ShipStore(db).keep_pass("S1", "hormuz"))
    assert len(db.writes) == 3 and all("NOT EXISTS" in sql and rows == [("S1", "hormuz")] for sql, rows in db.writes)
    db.writes.clear()
    asyncio.run(ShipStore(db).undo_remeasure("hormuz"))
    deletes = [sql for sql, _ in db.writes if sql.startswith("DELETE FROM ship_") and "before_remeasure WHERE" not in sql]
    assert len(deletes) == 2 and all("NOT EXISTS" in sql and "before_remeasure" in sql for sql in deletes)
    assert all(rows == [("hormuz",)] for _, rows in db.writes)
