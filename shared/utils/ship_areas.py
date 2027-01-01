"""The waters collector-ships photographs, and which satellite tiles hold them. Pure; no I/O.

Tile names were checked against each scene's own published corners on 25 December 2026, those of the Taiwan Strait on 1 January 2027. `clear` is how often a pass in November
and December had open sky over the water: it says how much to expect from photos there, and radar covers the rest.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class ShipArea:
    key: str
    name: str
    prefix: str                              # a contact's label: HZ-0142
    box: Tuple[float, float, float, float]   # south, west, north, east
    tiles: Tuple[str, ...]                   # Sentinel-2 grid squares
    clear: str
    priority: int                            # 1 is read first and last to stop for the radar budget; 4 stops first
    regular: bool = False                    # days seen here count towards "Gulf regular"


AREAS: Tuple[ShipArea, ...] = (
    ShipArea("hormuz", "Strait of Hormuz", "HZ", (26.13, 55.70, 26.85, 56.95), ("40RCQ", "40RDQ"), "10 of 14", 1, True),
    ShipArea("fujairah", "Fujairah anchorage", "FJ", (24.95, 56.35, 25.60, 56.85), ("40RDN", "40RDP"), "10 of 14", 1, True),
    ShipArea("kharg", "Kharg Island", "KH", (28.95, 50.10, 29.45, 50.60), ("39RVN",), "14 of 26", 1, True),
    ShipArea("bab_el_mandeb", "Bab el-Mandeb", "BM", (12.30, 43.16, 12.95, 43.65), ("38PLU", "38PLV"), "most passes", 1),
    ShipArea("suez", "Suez north entrance", "SZ", (31.25, 32.15, 31.60, 32.75), ("36RVV",), "9 of 16", 2),
    ShipArea("laconian_gulf", "Laconian Gulf", "LG", (36.35, 22.50, 36.75, 23.05), ("34SFF",), "5 of 25", 2),
    ShipArea("bosporus", "Bosporus, Black Sea side", "BS", (41.22, 28.90, 41.45, 29.45), ("35TPF",), "3 of 27", 3),
    ShipArea("novorossiysk", "Novorossiysk", "NV", (44.50, 37.74, 44.75, 38.00), ("37TDK",), "2 of 28", 3),
    ShipArea("kerch", "Kerch Strait", "KR", (45.05, 36.43, 45.35, 36.80), ("37TCL",), "1 of 17", 3),
    ShipArea("primorsk", "Primorsk", "PR", (60.15, 28.45, 60.40, 28.95), ("35VNG",), "1 of 22", 3),
    ShipArea("singapore", "Singapore Strait", "SG", (1.05, 103.75, 1.35, 104.10), ("48NUG",), "0 of 14", 3),
    ShipArea("taiwan_kinmen", "Kinmen and Xiamen", "KM", (24.33, 118.05, 24.62, 118.55), ("50RPN",), "5 of 14", 4),
    ShipArea("taiwan_kaohsiung", "Kaohsiung", "KA", (22.50, 120.10, 22.80, 120.36), ("51QTF",), "8 of 15", 4),
    ShipArea("taiwan_middle", "Middle of the Taiwan Strait", "TW", (24.90, 120.05, 25.27, 120.65), ("51RTH",), "2 of 29", 4),
)
BY_KEY: Dict[str, ShipArea] = {a.key: a for a in AREAS}


def inside(box: Tuple[float, float, float, float], lat: float, lon: float) -> bool:
    return box[0] <= lat <= box[2] and box[1] <= lon <= box[3]


def area_of(lat: Optional[float], lon: Optional[float]) -> Optional[str]:
    if lat is None or lon is None:
        return None
    return next((a.key for a in AREAS if inside(a.box, lat, lon)), None)


__all__ = ["AREAS", "BY_KEY", "ShipArea", "area_of", "inside"]
