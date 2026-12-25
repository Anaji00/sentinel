"""When Sentinel-1 last looked at a place, from Copernicus's own catalogue.

A radar reading is only as old as its pass. collector-sar used to date every reading with the day it asked, so a six-day-old look read
as today's; collector-ships needs the minute, to compare a hull with a ship's reported position. Uses the login in CDSE_CLIENT_ID and
CDSE_CLIENT_SECRET; listing passes costs nothing from the monthly allowance.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Tuple

import aiohttp

TOKEN_URL = "https://identity.dataspace.copernicus.eu/auth/realms/CDSE/protocol/openid-connect/token"
CATALOG_URL = "https://sh.dataspace.copernicus.eu/catalog/v1/search"
HEADERS = {"User-Agent": "Sentinel-Intelligence-Platform/1.0 (self-hosted research)"}
TIMEOUT = aiohttp.ClientTimeout(total=60)


class CopernicusUnavailable(Exception):
    """Copernicus did not answer, or refused."""


@dataclass(frozen=True)
class RadarPass:
    scene: str
    seen_at: datetime
    until: datetime


class RadarLogin:
    """A Copernicus token, asked for again a minute before it runs out."""

    def __init__(self, client_id: str, client_secret: str):
        self._id, self._secret = client_id, client_secret
        self._token, self._until = "", 0.0

    async def header(self, session: aiohttp.ClientSession) -> Dict[str, str]:
        if time.monotonic() >= self._until:
            form = {"grant_type": "client_credentials", "client_id": self._id, "client_secret": self._secret}
            async with session.post(TOKEN_URL, data=form, timeout=TIMEOUT) as resp:
                if resp.status != 200:
                    raise CopernicusUnavailable(f"Copernicus login refused: HTTP {resp.status}")
                body = await resp.json(content_type=None)
            self._token = str(body["access_token"])
            self._until = time.monotonic() + max(30.0, float(body.get("expires_in", 300)) - 60)
        return {**HEADERS, "Authorization": f"Bearer {self._token}"}


def passes_from(features: List[Dict[str, Any]]) -> List[RadarPass]:
    """Catalogue entries as passes: the slices of one flyover are 25 seconds apart and count once. Oldest first."""
    stamps = []
    for f in features:
        try:
            at = datetime.fromisoformat(str(f["properties"]["datetime"]).replace("Z", "+00:00"))
            stamps.append((at, str(f["id"])))
        except (KeyError, TypeError, ValueError):
            continue
    out: List[RadarPass] = []
    for at, _scene in sorted(stamps):
        if out and (at - out[-1].until).total_seconds() <= 120:
            out[-1] = RadarPass(out[-1].scene, out[-1].seen_at, at)
        else:
            out.append(RadarPass(f"S1_{at:%Y%m%dT%H%M%S}", at, at))
    return out


async def list_passes(session: aiohttp.ClientSession, login: RadarLogin, box: Tuple[float, float, float, float], since: datetime, now: datetime) -> List[RadarPass]:
    south, west, north, east = box
    """The passes over (south, west, north, east) between two moments, oldest first."""
    body = {"bbox": [west, south, east, north], "collections": ["sentinel-1-grd"], "limit": 100,
            "datetime": f"{since:%Y-%m-%dT%H:%M:%SZ}/{now:%Y-%m-%dT%H:%M:%SZ}"}
    async with session.post(CATALOG_URL, json=body, headers=await login.header(session), timeout=TIMEOUT) as resp:
        if resp.status != 200:
            raise CopernicusUnavailable(f"radar catalogue: HTTP {resp.status}")
        return passes_from((await resp.json(content_type=None)).get("features") or [])


__all__ = ["CopernicusUnavailable", "RadarLogin", "RadarPass", "list_passes", "passes_from"]
