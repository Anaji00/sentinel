"""Draws shared/utils/territory_rings.py from Natural Earth's 1:10m country borders (public domain, nothing to run on the live host).

Usage: python scripts/draw_territory_rings.py ne_10m_admin_0_countries.geojson > shared/utils/territory_rings.py

For each country two outlines: the land without a strip along the shore, for the airspace label, and the shore with the sea out to 12 nautical
miles, for the waters. Sea that is also within 12 miles of a neighbour belongs to neither, so a disputed or unclear border is never drawn.
"""
from __future__ import annotations

import json
import sys
from typing import Dict, List, Tuple

from shapely.geometry import LineString, Polygon, box, shape
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

STRIP, SEA, SMOOTH = 0.15, 0.2, 0.08        # degrees: shore kept out of the airspace, 12 nautical miles, how far a smoothed line may stray
# Water that country borders take for land, or for open sea: ships lie there, far from the coast
MARACAIBO = Polygon([(-71.75, 11.0), (-71.4, 11.0), (-70.9, 9.9), (-70.9, 9.2), (-71.6, 8.95), (-72.1, 9.5), (-71.9, 10.3)])
ORINOCO = LineString([(-60.3, 8.6), (-61.3, 8.5), (-62.0, 8.55), (-62.7, 8.3), (-63.55, 8.15)]).buffer(0.12)
GOLAN = box(35.66, 32.7, 36.0, 33.25)       # given to Israel by Natural Earth, to Syria by the map's boxes

# ring name: countries under the airspace, country of the waters, the map's box (south, north, west, east)
WANTED: Dict[str, Tuple[List[str], List[str], Tuple[float, float, float, float]]] = {
    "ISRAEL": (["Israel", "Palestine"], ["Israel"], (29, 34, 34, 35.5)),
    "LEBANON": ([], ["Lebanon"], (33, 34.8, 34.9, 36.7)),        # no area on the map at all; named by territory_outlines.sea_name
    "SYRIA": (["Syria"], ["Syria"], (32, 37.5, 35.5, 42.5)),
    "YEMEN": (["Yemen"], ["Yemen"], (12, 19.1, 42, 54.6)),
    "SOMALIA": (["Somalia", "Somaliland"], ["Somalia", "Somaliland"], (-3, 12.2, 40, 52)),
    "VENEZUELA": (["Venezuela"], ["Venezuela"], (0, 12.5, -75, -59)),
    "COLOMBIA": ([], ["Colombia"], (-5, 15, -80, -65)),          # no airspace label, so one outline holds land and sea
    "CUBA": ([], ["Cuba", "US Naval Base Guantanamo Bay"], (19, 24, -86, -73)),   # no area on the map; named by territory_outlines.in_cuba
    "LIBYA": (["Libya"], ["Libya"], (30, 34, 10, 25)),
    "SUDAN": (["Sudan"], ["Sudan"], (3, 22.2, 32, 38.2)),
}


def rings(area: BaseGeometry, least: float) -> List[List[Tuple[float, float]]]:
    """The outer lines of an area's parts as (lat, lon), smoothed and rounded to 0.05 degrees, without parts smaller than `least`."""
    out: List[List[Tuple[float, float]]] = []
    for part in sorted((p for p in getattr(area, "geoms", [area]) if isinstance(p, Polygon)), key=lambda p: -p.area):
        line = Polygon(part.exterior).simplify(SMOOTH)
        points = [(round(round(y / 0.05) * 0.05, 2), round(round(x / 0.05) * 0.05, 2)) for x, y in line.exterior.coords[:-1]]
        if line.area >= least:
            out.append([p for i, p in enumerate(points) if p != points[i - 1]])
    return out


def draw(path: str) -> Dict[str, List[List[Tuple[float, float]]]]:
    with open(path, encoding="utf-8") as f:
        country = {c["properties"]["ADMIN"]: shape(c["geometry"]).buffer(0) for c in json.load(f)["features"]}
    golan = country["Israel"].intersection(GOLAN)
    every = unary_union(list(country.values()))
    out: Dict[str, List[List[Tuple[float, float]]]] = {}
    for name, (under, of, (south, north, west, east)) in WANTED.items():
        clip, near = box(west, south, east, north), box(west - 2, south - 2, east + 2, north + 2)
        land = unary_union([country[c] for c in under]).intersection(near)
        own = unary_union([country[c] for c in of]).intersection(near)
        if name == "SYRIA":
            land, own = land.union(golan), own.union(golan)
        if name == "VENEZUELA":
            own = own.union(MARACAIBO)
        world = every.intersection(near)
        water = near.difference(world.buffer(1e-4))
        neighbours = world.difference(own).buffer(SEA)
        if name == "VENEZUELA":
            neighbours = neighbours.difference(MARACAIBO)
        inner = land.difference(water.buffer(STRIP)).difference(ORINOCO).difference(MARACAIBO.buffer(STRIP))
        shore = own.intersection(water.buffer(STRIP * 2).union(ORINOCO.buffer(STRIP))) if under else own
        waters = shore.union(own.buffer(SEA).intersection(water).difference(neighbours)).buffer(0.05).buffer(-0.05)
        if under:
            out[name + "_LAND"] = rings(inner.intersection(clip), 0.1)
        out[name] = rings(waters.intersection(clip), 0.05)
    return out


def module(drawn: Dict[str, List[List[Tuple[float, float]]]]) -> str:
    lines = ['"""Outlines as (latitude, longitude), drawn by scripts/draw_territory_rings.py. Do not edit by hand; see territory_outlines.py."""',
             "from __future__ import annotations", "", "from typing import Sequence, Tuple", "", "Ring = Sequence[Tuple[float, float]]"]
    for name, shapes in drawn.items():
        lines += ["", f"{name}: Sequence[Ring] = ("]
        for ring in shapes:
            lines.append("    (")
            lines += ["        " + " ".join(f"({a:g}, {b:g})," for a, b in ring[i:i + 9]) for i in range(0, len(ring), 9)]
            lines.append("    ),")
        lines.append(")")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    sys.stdout.write(module(draw(sys.argv[1])))
