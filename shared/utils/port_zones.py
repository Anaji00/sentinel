"""Harbours where a silent hull is moored, not dark. Pure; no I/O.

Built 5 December 2026. In the 7 days to 5 December, 66% of vessel_dark events (2,336 of 3,518) were last seen in 23 cells of 0.1 degree, and
every cell was a harbour or its approach. Boats tied up there switch their transponders off or fall out of range, and the detector reported each
one; a cascade scenario was then written about "a coordinated Iranian naval exercise" from three yachts in Dubai marina.

The circles below were drawn from where those hulls were last seen (21 days, centre of each cluster) and named from the coast they sit on.
They are approximate on purpose: a hull stopped inside one is treated as in port. A hull moving faster than PORT_MAX_KNOTS is not, and a
hull whose speed is unknown inside a zone is treated as in port, because at the last report it was inside a harbour.
"""
from __future__ import annotations

import math
from typing import Optional, Tuple

PORT_MAX_KNOTS = 3.0
EARTH_RADIUS_KM = 6371.0

# (name, latitude, longitude, radius km)
PORT_ZONES: Tuple[Tuple[str, float, float, float], ...] = (
    ("Dubai ports and marinas", 25.14, 55.16, 12.0),
    ("Manila", 14.56, 120.92, 12.0),
    ("Manila Bay west", 14.52, 120.74, 20.0),
    ("Central Vietnam coast", 14.57, 109.06, 8.0),
    ("Singapore anchorages", 1.24, 103.85, 22.0),
    ("Singapore east", 1.31, 104.06, 14.0),
    ("Singapore west", 1.26, 103.62, 8.0),
    ("Kota Kinabalu", 6.04, 116.09, 10.0),
    ("Varna", 43.19, 27.85, 14.0),
    ("Burgas", 42.42, 27.69, 8.0),
    ("Izmit Bay", 40.84, 29.28, 8.0),
    ("Bonny and Port Harcourt", 4.74, 7.12, 10.0),
    ("Tamsui and Taipei", 25.15, 121.30, 13.0),
)


def _km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def port_of(lat: Optional[float], lon: Optional[float]) -> Optional[str]:
    """The harbour a position is inside, or None."""
    if lat is None or lon is None:
        return None
    for name, zlat, zlon, radius in PORT_ZONES:
        if _km(float(lat), float(lon), zlat, zlon) <= radius:
            return name
    return None


def moored_in_port(lat: Optional[float], lon: Optional[float], speed_knots: Optional[float]) -> Optional[str]:
    """The harbour a silent hull was last seen stopped in, or None when it was elsewhere or moving at speed."""
    name = port_of(lat, lon)
    if name is None:
        return None
    if speed_knots is not None and float(speed_knots) > PORT_MAX_KNOTS:
        return None
    return name


__all__ = ["PORT_MAX_KNOTS", "PORT_ZONES", "moored_in_port", "port_of"]
