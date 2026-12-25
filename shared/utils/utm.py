"""Latitude and longitude to UTM metres and back (WGS84). Pure; works on numbers and on numpy arrays.

Satellite scenes are laid out in UTM metres and ships are reported in degrees. Krueger's series to the fourth order, good to
well under a centimetre inside a zone, which is far finer than a 10 m pixel. EPSG 326xx is north, 327xx is south.
"""
from __future__ import annotations

from typing import Any, Tuple

import numpy as np

_A, _F, _K0 = 6378137.0, 1 / 298.257223563, 0.9996
_N = _F / (2 - _F)
_RADIUS = _A / (1 + _N) * (1 + _N**2 / 4 + _N**4 / 64)
_E = 2 * np.sqrt(_N) / (1 + _N)
_ALPHA = (_N / 2 - 2 * _N**2 / 3 + 5 * _N**3 / 16 + 41 * _N**4 / 180, 13 * _N**2 / 48 - 3 * _N**3 / 5 + 557 * _N**4 / 1440,
          61 * _N**3 / 240 - 103 * _N**4 / 140, 49561 * _N**4 / 161280)
_BETA = (_N / 2 - 2 * _N**2 / 3 + 37 * _N**3 / 96 - _N**4 / 360, _N**2 / 48 + _N**3 / 15 - 437 * _N**4 / 1440,
         17 * _N**3 / 480 - 37 * _N**4 / 840, 4397 * _N**4 / 161280)
_DELTA = (2 * _N - 2 * _N**2 / 3 - 2 * _N**3 + 116 * _N**4 / 45, 7 * _N**2 / 3 - 8 * _N**3 / 5 - 227 * _N**4 / 45,
          56 * _N**3 / 15 - 136 * _N**4 / 35, 4279 * _N**4 / 630)


def epsg_for(lat: float, lon: float) -> int:
    zone = int((lon + 180) // 6) % 60 + 1
    return (32600 if lat >= 0 else 32700) + zone


def _zone(epsg: int) -> Tuple[float, float]:
    """(central meridian in radians, false northing)."""
    base, zone = divmod(int(epsg), 100)
    if base not in (326, 327) or not 1 <= zone <= 60:
        raise ValueError(f"EPSG {epsg} is not a UTM zone")
    return float(np.radians(zone * 6 - 183)), 0.0 if base == 326 else 10_000_000.0


def to_utm(lat: Any, lon: Any, epsg: int) -> Tuple[Any, Any]:
    """(easting, northing) in metres."""
    meridian, north0 = _zone(epsg)
    phi, lam = np.radians(lat), np.radians(lon) - meridian
    s = np.sin(phi)
    t = np.sinh(np.arctanh(s) - _E * np.arctanh(_E * s))
    xi, eta = np.arctan2(t, np.cos(lam)), np.arctanh(np.sin(lam) / np.sqrt(1 + t * t))
    x = eta + sum(a * np.cos(2 * j * xi) * np.sinh(2 * j * eta) for j, a in enumerate(_ALPHA, 1))
    y = xi + sum(a * np.sin(2 * j * xi) * np.cosh(2 * j * eta) for j, a in enumerate(_ALPHA, 1))
    return 500_000.0 + _K0 * _RADIUS * x, north0 + _K0 * _RADIUS * y


def from_utm(east: Any, north: Any, epsg: int) -> Tuple[Any, Any]:
    """(latitude, longitude) in degrees."""
    meridian, north0 = _zone(epsg)
    xi, eta = (north - north0) / (_K0 * _RADIUS), (east - 500_000.0) / (_K0 * _RADIUS)
    x = xi - sum(b * np.sin(2 * j * xi) * np.cosh(2 * j * eta) for j, b in enumerate(_BETA, 1))
    y = eta - sum(b * np.cos(2 * j * xi) * np.sinh(2 * j * eta) for j, b in enumerate(_BETA, 1))
    chi = np.arcsin(np.sin(x) / np.cosh(y))
    lat = chi + sum(d * np.sin(2 * j * chi) for j, d in enumerate(_DELTA, 1))
    return np.degrees(lat), np.degrees(meridian + np.arctan2(np.sinh(y), np.cos(x)))


__all__ = ["epsg_for", "from_utm", "to_utm"]
