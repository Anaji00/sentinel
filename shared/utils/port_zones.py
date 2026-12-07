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
PORT_ENTER_KM = 3.0
PORT_EXIT_KM = 4.0
PORT_VISIT_MIN_HOURS = 3.0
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
    # Major global energy/container anchorages (GFW / World Port Index)
    ("Fujairah Anchorage", 25.18, 56.45, 18.0),
    ("Ras Tanura", 26.67, 50.17, 15.0),
    ("Jebel Ali", 25.01, 55.02, 12.0),
    ("Port Said", 31.26, 32.32, 12.0),
    ("Suez South Anchorage", 29.92, 32.56, 12.0),
    ("Rotterdam Europort", 51.96, 4.05, 18.0),
    ("Gibraltar Bay", 36.13, -5.38, 12.0),
    ("Novorossiysk Port", 44.71, 37.80, 10.0),
    ("Shanghai Yangshan", 30.63, 122.07, 20.0),
    ("Kaohsiung Port", 22.61, 120.27, 12.0),
    ("Busan Port", 35.10, 129.04, 14.0),
    ("Houston Ship Channel", 29.35, -94.75, 18.0),
    ("Los Angeles and Long Beach", 33.74, -118.27, 16.0),
)


def _km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def port_of(lat: Optional[float], lon: Optional[float], *, hysteresis_extra_km: float = 0.0) -> Optional[str]:
    """The harbour a position is inside, or None."""
    if lat is None or lon is None:
        return None
    extra = max(0.0, float(hysteresis_extra_km))
    for name, zlat, zlon, radius in PORT_ZONES:
        if _km(float(lat), float(lon), zlat, zlon) <= (radius + extra):
            return name
    return None


def moored_in_port(
    lat: Optional[float],
    lon: Optional[float],
    speed_knots: Optional[float],
    *,
    was_in_port: bool = False,
) -> Optional[str]:
    """The harbour a silent hull was last seen stopped in, using GFW 3 km/4 km exit hysteresis.

    When `was_in_port=True`, expands the exit boundary by `(PORT_EXIT_KM - PORT_ENTER_KM)` (1 km)
    so anchorage drift or GPS jitter does not toggle port status and trigger false dark alerts.
    """
    extra = (PORT_EXIT_KM - PORT_ENTER_KM) if was_in_port else 0.0
    name = port_of(lat, lon, hysteresis_extra_km=extra)
    if name is None:
        return None
    if speed_knots is not None and float(speed_knots) > PORT_MAX_KNOTS:
        return None
    return name


class PortHysteresisTracker:
    """GFW-style 3 km enter / 4 km exit port-visit hysteresis state machine per vessel."""

    def __init__(self) -> None:
        # vessel_key -> (port_name, entered_at_ts)
        self._in_port: dict[str, tuple[str, float]] = {}

    def update(
        self,
        vessel_key: str,
        lat: Optional[float],
        lon: Optional[float],
        speed_knots: Optional[float],
        ts: float,
    ) -> tuple[bool, Optional[str]]:
        """Return `(is_in_port, port_name)` applying enter/exit hysteresis."""
        prev = self._in_port.get(vessel_key)
        was_in = prev is not None
        port = moored_in_port(lat, lon, speed_knots, was_in_port=was_in)
        if port is not None:
            if not was_in:
                self._in_port[vessel_key] = (port, float(ts))
            return True, port
        if was_in:
            # Must travel past the exit hysteresis boundary (or exceed PORT_MAX_KNOTS) to leave port
            self._in_port.pop(vessel_key, None)
        return False, None

    def is_in_port(self, vessel_key: str) -> bool:
        return vessel_key in self._in_port


__all__ = [
    "PORT_ENTER_KM",
    "PORT_EXIT_KM",
    "PORT_MAX_KNOTS",
    "PORT_VISIT_MIN_HOURS",
    "PORT_ZONES",
    "PortHysteresisTracker",
    "moored_in_port",
    "port_of",
]
