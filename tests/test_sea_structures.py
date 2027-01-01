"""The map of jetties, breakwaters and islands that radar must not call ships."""
import json

import numpy as np
import pytest

from shared.utils import sea_structures as ss
from shared.utils.ship_areas import AREAS, BY_KEY
from shared.utils.ship_detect import scan_radar
from shared.utils.utm import epsg_for, to_utm


def _around(area: str, lat: float, lon: float, half: int = 32) -> np.ndarray:
    box = BY_KEY[area].box
    epsg = epsg_for((box[0] + box[2]) / 2, (box[1] + box[3]) / 2)
    x, y = to_utm(lat, lon, epsg)
    drawn = ss.structure_map(area, epsg, float(x) - half * 20, float(y) + half * 20, 20.0, 2 * half, 2 * half)
    assert drawn is not None
    return drawn


def test_cells_are_packed_into_runs_and_drawn_where_they_were():
    runs = ss.pack([(5, 8), (5, 7), (4, 7), (5, 7), (5, 11)])
    assert runs == [[4, 7, 1], [5, 7, 2], [5, 11, 1]]
    drawn = ss.draw(runs, east=0.0, north=400.0, pixel_m=20.0, rows=20, cols=20)
    assert drawn[14, 7] and drawn[15, 7] and drawn[12, 5] and not drawn[14, 14] and not drawn[8, 7]
    assert not ss.draw([], 0.0, 400.0, 20.0, 20, 20).any()


def test_every_area_is_drawn_on_the_grid_radar_is_read_on():
    held = json.loads(ss.DATA.read_text(encoding="utf-8"))
    for a in AREAS:
        assert held[a.key]["epsg"] == epsg_for((a.box[0] + a.box[2]) / 2, (a.box[1] + a.box[3]) / 2), a.key
        # A year of photos of the middle of the Taiwan Strait shows nothing that stands still: it is open sea, and must be held as looked at.
        assert bool(held[a.key]["runs"]) == (a.key != "taiwan_middle"), a.key
    assert ss.structure_map("nowhere", 32640, 0.0, 0.0, 20.0, 5, 5) is None


@pytest.mark.parametrize("area, lat, lon", [
    ("hormuz", 26.1785, 56.5461),        # a rock island north-east of Musandam
    ("kharg", 29.2263, 50.2870),         # the western loading terminal
    ("kharg", 29.2241, 50.3403),         # the eastern one
    ("fujairah", 25.5396, 56.3745),      # a harbour breakwater
    ("fujairah", 25.2049, 56.3702),      # the oil pier
])
def test_what_radar_called_a_ship_of_over_400_m_is_on_the_map(area, lat, lon):
    assert _around(area, lat, lon)[28:36, 28:36].any()


def test_water_where_ships_anchor_is_free():
    # Two of the largest ships of 21 and 26 December 2026.
    assert not _around("fujairah", 25.2627, 56.7410).any() and not _around("hormuz", 26.1468, 56.5984).any()


def test_a_jetty_is_told_from_the_ship_beside_it():
    power = np.random.default_rng(3).gamma(4, 0.004, (300, 300))
    power[90:110, 100:103] = 3.0
    power[90:110, 140:143] = 3.0
    built = np.zeros(power.shape, bool)
    built[85:115, 98:105] = True
    scan = scan_radar(power, np.ones(power.shape, bool), np.zeros(power.shape, bool), 20.0, built)
    assert [round(h.col) for h in scan.hulls] == [141] and [round(h.col) for h in scan.structures] == [101]
