"""Rough outlines of the countries and the strait whose labels are plain boxes on the map. Pure; no I/O.

regions.geojson holds only boxes. "Iranian Territorial" is the box 25 to 31 N, 48 to 57.5 E, so Dubai, Sharjah, Jebel Ali, Qatar, Bahrain,
Kuwait and Ras Tanura all carried Iran's name: all 115 silent ships given that label on 30 and 31 December 2026 lay on the Emirates' side.
"North Korean Waters" likewise holds Seoul and Incheon, and Israel's box holds Beirut. Where a country's airspace and its waters are the same box,
the airspace names every point, so each ship off Haifa, Tartus, Hodeidah or Mogadishu was reported as lying on dry land (implausible_position).

With TERRITORY_OUTLINES=1 a label in _RINGS is given only inside its outline; elsewhere the next smallest region that holds the point names it, which for
the Gulf is "Persian Gulf", and off Trinidad "Caribbean Sea". An airspace outline stops about 15 km short of the shore, so a ship in harbour lies
in the country's waters and a ship well inland is still caught.

Iran: the Gulf line follows the boundaries agreed with Saudi Arabia, Qatar, Bahrain and Oman. Off the Emirates, where none is in force, it is drawn by hand
south of Abu Musa, which Iran holds and the Emirates claim. Korea follows the line of demarcation, and the Northern Limit Line in the Yellow Sea.
Hormuz runs to the line from Ras Limah to Ras al Kuh where the Gulf of Oman begins, so Fujairah, Sohar and Jask lie outside it.
The others are drawn by scripts/draw_territory_rings.py, and sea within 12 miles of two countries is given to neither. Israel's airspace takes in Gaza and the
West Bank, which its control area covers; its waters leave out Gaza's. About 1% of each country's land falls outside. For naming a place, not for law.

A corrected name must not make a sensitive place count for less. Waters the boxes covered by mistake, and that no other area on the map names, get one here:
Lebanon, the Levantine Sea off Gaza and beyond the 12 miles, the Gulf of Aden's eastern part and the Somali Basin. Off Fujairah ships meet to transfer oil, so that
water is called Gulf of Oman but keeps the weight of the strait (weighed_as). The Emirates' side of the Gulf does not keep Iran's: that rested on a wrong country.

"Strait of Malacca" has no outline. Its box lies off Malaysia's east coast and misses most of the strait, which needs a new area on the map.
"""
from __future__ import annotations

from typing import Dict, Optional, Sequence, Tuple

from shared.utils import territory_rings as drawn
from shared.utils.territory_rings import Ring

IRAN: Ring = (
    # The Gulf, from the mouth of the Shatt al-Arab south-east
    (29.85, 48.60), (29.45, 49.00), (28.85, 49.45), (28.40, 49.75), (28.10, 49.98), (27.90, 50.08), (27.87, 50.20), (27.93, 50.32), (27.44, 50.62), (27.17, 50.90), (27.05, 51.10),
    (27.01, 51.38), (26.94, 51.73), (26.56, 52.20), (26.11, 52.71), (25.53, 53.03), (25.60, 54.00), (25.68, 54.60), (25.72, 55.10), (26.00, 55.45), (26.25, 55.70),
    (26.47, 55.87), (26.52, 56.14), (26.60, 56.28), (26.73, 56.68), (26.65, 56.76), (26.37, 56.80), (25.76, 56.86),
    # The Gulf of Oman, to the Pakistani coast
    (25.20, 57.30), (24.75, 58.50), (24.60, 60.00), (24.60, 61.60), (25.20, 61.60),
    # Pakistan, Afghanistan, Turkmenistan
    (26.20, 61.85), (26.65, 63.15), (27.25, 63.30), (28.00, 62.75), (28.55, 62.65), (29.40, 61.50), (29.86, 60.87), (31.00, 61.80), (31.38, 61.70), (31.50, 60.85), (33.50, 60.55),
    (34.50, 60.90), (35.60, 61.25), (36.60, 61.15), (37.40, 59.35), (38.20, 57.30), (38.10, 56.30), (37.45, 54.80), (37.35, 53.90),
    # The Caspian, Azerbaijan, Armenia, Turkey
    (37.60, 52.00), (38.44, 48.90), (38.85, 48.05), (39.40, 48.35), (39.68, 47.95), (38.90, 46.50), (38.87, 46.15), (39.00, 45.45), (39.78, 44.60), (39.40, 44.05),
    (38.30, 44.30), (37.20, 44.80),
    # Iraq
    (36.60, 45.05), (35.80, 45.90), (35.10, 46.15), (34.00, 45.50), (33.60, 45.90), (33.00, 46.10), (32.40, 47.40), (31.80, 47.75), (31.00, 47.68), (30.98, 48.02), (30.45, 48.03),
    (30.10, 48.45),
)

NORTH_KOREA: Ring = (
    # The Yellow Sea, from the mouth of the Yalu; south along the Northern Limit Line, which leaves Baengnyeong and Yeonpyeong to the South
    (39.80, 124.15), (39.50, 123.60), (38.05, 124.10), (38.05, 124.90), (37.72, 125.25), (37.72, 125.75), (37.80, 126.20),
    # The line of demarcation
    (37.76, 126.55), (37.95, 126.68), (38.15, 126.95), (38.33, 127.15), (38.32, 127.80), (38.38, 128.20), (38.62, 128.36),
    # The Sea of Japan, to the mouth of the Tumen
    (38.62, 131.00), (41.50, 131.00), (42.29, 130.70),
    # China
    (42.70, 130.25), (43.00, 130.05), (42.95, 129.85), (42.43, 129.70), (42.43, 129.35), (42.00, 128.95), (42.00, 128.05), (41.40, 128.10), (41.58, 127.10), (41.80, 126.90),
    (41.35, 126.40), (40.90, 125.85), (40.60, 125.10), (40.10, 124.37),
)

HORMUZ: Ring = ((27.20, 55.90), (26.00, 55.90), (25.94, 56.46), (25.80, 57.30), (27.20, 57.30))

# The anchorages of Fujairah and Khor Fakkan and the transfer area off them
FUJAIRAH: Ring = ((25.70, 56.25), (25.70, 57.00), (24.90, 57.00), (24.90, 56.30))

LEVANTINE_SEA: Ring = ((31.33, 34.00), (31.20, 34.25), (31.40, 34.70), (32.00, 35.10), (33.10, 35.50), (34.70, 36.30), (36.00, 36.30), (36.00, 35.50), (34.00, 35.50), (34.00, 34.00))
GULF_OF_ADEN_EAST: Ring = ((13.50, 46.50), (14.50, 49.50), (16.00, 52.30), (16.40, 53.50), (16.40, 54.00), (12.00, 54.00), (12.00, 52.00), (13.50, 52.00))
SOMALI_BASIN: Ring = ((11.90, 51.20), (11.90, 52.00), (-3.00, 52.00), (-3.00, 41.80), (-1.70, 41.50), (0.00, 42.60), (2.00, 45.30), (5.30, 48.50), (8.00, 49.80), (10.40, 51.00))

# What a place is called where no area on the map names it, or only the Mediterranean as a whole. The first outline that holds the point.
_SEAS: Tuple[Tuple[str, Sequence[Ring]], ...] = (
    ("Lebanese Territorial", drawn.LEBANON), ("Levantine Sea", (LEVANTINE_SEA,)), ("Gulf of Aden", (GULF_OF_ADEN_EAST,)), ("Somali Basin", (SOMALI_BASIN,)))
# Cuba and its waters to 12 nautical miles, which the map has only as Caribbean Sea and Gulf of Mexico. Its own switch, CUBA_IN_SIGNALS.
CUBA_NAME = "Cuban Territorial"
SEA_NAMES = frozenset(name for name, _ in _SEAS) | {CUBA_NAME}

_RINGS: Dict[str, Sequence[Ring]] = {
    "Strait of Hormuz": (HORMUZ,),
    "Iranian Territorial": (IRAN,), "Iran Airspace": (IRAN,),
    "North Korean Waters": (NORTH_KOREA,), "North Korea ADIZ": (NORTH_KOREA,),
    "Israeli Territorial": drawn.ISRAEL, "Israeli Airspace": drawn.ISRAEL_LAND,
    "Syrian Territorial": drawn.SYRIA, "Syrian Airspace": drawn.SYRIA_LAND,
    "Yemeni Territorial": drawn.YEMEN, "Yemeni Airspace": drawn.YEMEN_LAND,
    "Somali Territorial": drawn.SOMALIA, "Somali Airspace": drawn.SOMALIA_LAND,
    "Venezuelan Territorial": drawn.VENEZUELA, "Venezuelan Airspace": drawn.VENEZUELA_LAND,
    "Colombian Territorial": drawn.COLOMBIA,
    "Libyan Territorial": drawn.LIBYA, "Libyan Airspace": drawn.LIBYA_LAND,
    "Sudanese Territorial": drawn.SUDAN, "Sudanese Airspace": drawn.SUDAN_LAND,
}


def _inside(ring: Ring, lat: float, lon: float) -> bool:
    inside = False
    for (lat_a, lon_a), (lat_b, lon_b) in zip(ring, (*ring[1:], ring[0])):
        if (lat_a > lat) != (lat_b > lat) and lon < lon_a + (lat - lat_a) * (lon_b - lon_a) / (lat_b - lat_a):
            inside = not inside
    return inside


def may_name(region: str, lat: float, lon: float) -> bool:
    """Whether this region's name is right for a point inside its box. True for every region that has no outline."""
    rings = _RINGS.get(region)
    return rings is None or any(_inside(ring, lat, lon) for ring in rings)



def in_cuba(lat: float, lon: float) -> bool:
    return any(_inside(ring, lat, lon) for ring in drawn.CUBA)


def sea_name(region: Optional[str], lat: float, lon: float) -> Optional[str]:
    """The region, or a closer name for a point the map leaves without one."""
    if region not in (None, "Mediterranean Sea"):
        return region
    return next((name for name, rings in _SEAS if any(_inside(ring, lat, lon) for ring in rings)), region)


def weighed_as(region: Optional[str], lat: Optional[float], lon: Optional[float]) -> Optional[str]:
    """The region whose limits and risk weights hold at a point. Differs from its name only off Fujairah, which weighs as the strait of Hormuz.
    Needs no switch: while TERRITORY_OUTLINES is off, that water is called Strait of Hormuz anyway."""
    if region == "Gulf of Oman" and lat is not None and lon is not None and _inside(FUJAIRAH, float(lat), float(lon)):
        return "Strait of Hormuz"
    return region


__all__ = ["HORMUZ", "IRAN", "NORTH_KOREA", "CUBA_NAME", "SEA_NAMES", "in_cuba", "may_name", "sea_name", "weighed_as"]
