"""TERRITORY_OUTLINES: the boxes on the map called Dubai Iranian, Seoul North Korean and a ship in Haifa inland (1 Jan 2027)."""
import asyncio
import json

import pytest

from shared.utils import conflict_zones, osint_bridges, regions
from shared.utils.maritime_behaviour import implausible_position
from shared.utils.streaming_detectors import sts_zone_risk_multiplier
from shared.utils.switches import TERRITORY_OUTLINES
from shared.utils.territory_outlines import weighed_as

IRANIAN = "Iranian Territorial"
GULF_NEIGHBOURS = {"Dubai": (25.27, 55.25), "Sharjah": (25.38, 55.35), "Jebel Ali": (25.0, 55.05), "Ras al-Khaimah": (25.85, 55.95), "Doha": (25.3, 51.6),
                   "Ras Laffan": (25.95, 51.65), "Bahrain": (26.2, 50.65), "Ras Tanura": (26.65, 50.2), "Jubail": (27.05, 49.75), "Kuwait": (29.4, 48.1),
                   "Arabi Island": (27.78, 50.17)}
IRAN = {"Kharg": (29.25, 50.3), "Bushehr": (28.95, 50.75), "Assaluyeh": (27.45, 52.55), "Bandar Abbas": (27.1, 56.2), "Qeshm": (26.8, 55.8),
        "Lavan": (26.8, 53.3), "Kish": (26.53, 53.98), "Sirri": (25.9, 54.53), "Farsi": (27.99, 50.17), "Abu Musa": (25.87, 55.03)}


@pytest.fixture(params=["shapely", "boxes"])
def on(request, monkeypatch):
    """Both ways of looking a place up: the index, and the boxes used where shapely is missing."""
    if request.param == "boxes":
        monkeypatch.setattr(regions, "_tree", None)
        monkeypatch.setattr(regions, "_fallback_boxes", [(n, p.bounds[1], p.bounds[3], p.bounds[0], p.bounds[2])
                                                         for n, p in zip(regions._polygon_names, regions._polygons)])
    monkeypatch.setenv(TERRITORY_OUTLINES, "1")


def test_without_the_switch_nothing_changes(monkeypatch):
    monkeypatch.delenv(TERRITORY_OUTLINES, raising=False)
    assert {regions.classify_region(*p) for p in GULF_NEIGHBOURS.values()} == {IRANIAN}, "the fault"
    assert regions.classify_region(37.45, 126.55) == "North Korean Waters", "Incheon"


def test_the_gulfs_other_shore_is_not_iranian(on):
    assert {n: regions.classify_region(*p) for n, p in GULF_NEIGHBOURS.items()} == dict.fromkeys(GULF_NEIGHBOURS, "Persian Gulf")
    assert {n: regions.classify_region(*p) for n, p in IRAN.items()} == dict.fromkeys(IRAN, IRANIAN)
    assert regions.classify_region(26.55, 56.4) == "Strait of Hormuz"
    assert regions.classify_region(35.7, 51.4) == "Iran Airspace" and regions.classify_region(33.3, 44.4) is None, "Tehran, and Baghdad"


def test_the_south_of_korea_is_not_the_north(on):
    assert regions.classify_region(37.45, 126.55) == "Yellow Sea" and regions.classify_region(38.2, 128.7) is None, "Incheon and Sokcho"
    for north in ((38.7, 125.3), (39.2, 127.5), (39.03, 125.75), (41.0, 129.9)):
        assert regions.classify_region(*north) in ("North Korean Waters", "North Korea ADIZ")


def test_a_corrected_ship_keeps_its_zone_and_exposure_and_is_not_called_inland(on):
    for place in GULF_NEIGHBOURS.values():
        now = regions.classify_region(*place)
        assert conflict_zones.region_zone_tags(now) == conflict_zones.region_zone_tags(IRANIAN)
        assert osint_bridges.vessel_exposure_tags(now, "Tanker") == osint_bridges.vessel_exposure_tags(IRANIAN, "Tanker")
        assert regions.is_sensitive_region(now) and implausible_position(*place) is None


HARBOURS = {"Israeli": {"Haifa": (32.82, 35.0), "Ashdod": (31.83, 34.65)}, "Syrian": {"Tartus": (34.9, 35.85), "Latakia": (35.52, 35.77)},
            "Yemeni": {"Hodeidah": (14.8, 42.9), "Ras Isa": (14.9, 42.9), "Mukalla": (14.53, 49.13), "Socotra": (12.5, 53.9)},
            "Somali": {"Mogadishu": (2.03, 45.34), "Kismayo": (-0.37, 42.55), "Hobyo": (5.35, 48.53)},
            "Venezuelan": {"Puerto Cabello": (10.5, -68.0), "Maracaibo": (10.65, -71.58), "Lake Maracaibo": (9.8, -71.5), "Puerto Ordaz": (8.28, -62.72)},
            "Libyan": {"Benghazi": (32.11, 20.05), "Brega": (30.42, 19.58)}, "Sudanese": {"Port Sudan": (19.6, 37.25)}}
INLAND = {"Israeli": (31.78, 35.2), "Syrian": (33.5, 36.3), "Yemeni": (15.35, 44.2), "Somali": (3.1, 43.65), "Venezuelan": (6.0, -64.0), "Libyan": (30.5, 16.0),
          "Sudanese": (19.13, 35.33)}


def test_without_the_switch_a_ship_in_harbour_is_called_inland(monkeypatch):
    monkeypatch.delenv(TERRITORY_OUTLINES, raising=False)
    assert all(implausible_position(*p) for ports in HARBOURS.values() for p in ports.values()), "the fault"


def test_a_ship_in_harbour_is_in_the_countrys_waters(on):
    for country, ports in HARBOURS.items():
        assert {n: regions.classify_region(*p) for n, p in ports.items()} == dict.fromkeys(ports, f"{country} Territorial")
        assert not any(implausible_position(*p) for p in ports.values())


def test_a_ship_well_inland_is_still_caught(monkeypatch):
    monkeypatch.setenv(TERRITORY_OUTLINES, "1")
    for country, place in INLAND.items():
        assert implausible_position(*place)["reported_region"] == f"{country} Airspace"
    assert implausible_position(27.32, 57.82)["reported_region"] == "Iran Airspace"


@pytest.mark.parametrize("name, place, label", [
    ("Trinidad", (10.65, -61.55), "Caribbean Sea"), ("Eilat and Aqaba", (29.5, 34.96), "Red Sea"),
    ("Jizan", (16.9, 42.5), "Red Sea"), ("Salalah", (16.95, 54.0), None),
    ("the Gulf of Venezuela", (11.6, -71.2), "Caribbean Sea"), ("Essequibo", (6.0, -60.5), None), ("Bogota", (4.7, -74.07), "Colombian Territorial"),
    ("Mosul", (36.3, 41.5), None)])
def test_a_neighbour_or_a_disputed_sea_has_the_neutral_name(on, name, place, label):
    assert regions.classify_region(*place) == label, name


def test_hormuz_is_the_strait_itself(on):
    for lane in ((26.55, 56.4), (26.5, 56.55), (26.1, 56.75), (25.95, 57.0), (26.6, 56.35)):
        assert regions.classify_region(*lane) == "Strait of Hormuz"
    for outside in ((25.18, 56.4), (25.35, 56.4), (24.5, 56.7), (25.64, 57.77)):
        assert regions.classify_region(*outside) == "Gulf of Oman"
        assert "zone:gulf_hormuz" in conflict_zones.region_zone_tags("Gulf of Oman")


def test_every_outline_is_whole_and_belongs_to_a_region_on_the_map():
    from shapely.geometry import Polygon
    from shared.utils import territory_outlines as t
    assert set(t._RINGS) | t.SEA_NAMES <= regions.get_all_region_names()
    assert all(Polygon(ring).is_valid for rings in [*t._RINGS.values(), *(r for _, r in t._SEAS), (t.FUJAIRAH,)] for ring in rings)


LEVANT = {"Beirut": (33.92, 35.5), "Tripoli": (34.47, 35.8), "Tyre": (33.27, 35.19), "Gaza's coast": (31.5, 34.3), "Gaza City": (31.5, 34.46), "off Naqoura": (33.1, 35.05),
          "40 km off Haifa": (32.85, 34.5), "off Tartus, by the border": (34.67, 35.85)}


def test_lebanon_and_gaza_stay_in_the_conflict_zone_at_the_same_weight(on):
    for name, place in LEVANT.items():
        region = regions.classify_region(*place)
        assert region == ("Lebanese Territorial" if name in ("Beirut", "Tripoli", "Tyre") else "Levantine Sea"), name
        assert conflict_zones.region_zone_tags(region) == ["zone:israel_levant"] and implausible_position(*place) is None
        assert regions.get_region_sensitivity_multiplier(region) == sts_zone_risk_multiplier(region) == 1.5
    assert regions.classify_region(34.65, 33.05) == regions.classify_region(36.6, 36.1) == "Mediterranean Sea", "Limassol and Iskenderun"


def test_open_sea_off_yemen_and_somalia_keeps_a_name_and_a_weight(on):
    assert regions.classify_region(14.0, 50.5) == regions.classify_region(12.9, 52.8) == "Gulf of Aden"
    assert regions.classify_region(5.0, 50.5) == "Somali Basin" and regions.get_region_sensitivity_multiplier("Somali Basin") == 1.4


def test_the_transfer_area_off_fujairah_weighs_as_the_strait_and_the_rest_of_the_gulf_does_not(on):
    def weighs(lat, lon):
        region = regions.classify_region(lat, lon)
        assert region == "Gulf of Oman"
        return weighed_as(region, lat, lon)
    # Fujairah, Khor Fakkan, and the four silent ships of 30 December
    for place in ((25.18, 56.4), (25.35, 56.4), (25.036, 56.713), (25.658, 56.515), (25.102, 56.82), (25.341, 56.858)):
        assert weighs(*place) == "Strait of Hormuz" and sts_zone_risk_multiplier(weighs(*place)) == 3.0
    for place in ((23.65, 58.6), (24.5, 56.7), (25.64, 57.77), (25.25, 60.6)):
        assert weighs(*place) == "Gulf of Oman"
    assert weighed_as("Persian Gulf", 25.27, 55.25) == "Persian Gulf" and weighed_as("Gulf of Oman", None, None) == "Gulf of Oman"


def test_a_silent_ship_off_fujairah_is_judged_as_in_the_strait_under_its_own_name(monkeypatch):
    from tests.test_dead_feed_is_not_dark_ships import _setup
    monkeypatch.setenv(TERRITORY_OUTLINES, "1")
    for lat, lon, reported in ((25.341, 56.858, True), (24.3, 58.9, False)):
        detector, redis, sink = _setup(last_seen_hours=13, since_hours=48, last_message_hours=0)      # past the strait's limit, short of the default 24
        key = "vessel:last_seen:412000001"
        redis.raw.kv[key] = json.dumps({**json.loads(redis.raw.kv[key]), "lat": lat, "lon": lon, "speed": 0.4, "region": "Gulf of Oman"})
        scored = []

        async def score(mmsi, gap, region, flags, heading):
            scored.append(region)
            return 0.5
        sink.score_vessel_dark = score
        asyncio.run(detector._check())
        assert scored == (["Strait of Hormuz"] if reported else [])
        assert [e.region for e in sink.stored] == (["Gulf of Oman"] if reported else [])
