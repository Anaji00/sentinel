"""
services/collector-ships/ship_images.py

Fetches the pieces of satellite pictures collector-ships reads: Sentinel-2 photos, Sentinel-1 radar passes and a land map.
Everything is free. The photos and the land map need no account; radar uses the Copernicus login collector-sar already has.

  Photos   Element 84's public copy of Sentinel-2 L2A on S3 (sentinel-cogs), usually there about five hours after the pass.
  Radar    Copernicus Sentinel Hub: the catalogue lists each pass with the moment it was taken, and the process service cuts out
           one area as a picture. Each request costs units from a monthly allowance; see radar_units.
  Land     ESA WorldCover 2021, 10 m, public S3.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import aiohttp
import numpy as np

from shared.utils.geotiff import Block, GeoTiffError, NeedMoreBytes, TiffImage, assemble, blocks_for, parse_header
from shared.utils.radar_passes import CopernicusUnavailable, RadarLogin, RadarPass, list_passes
from shared.utils.ship_areas import ShipArea
from shared.utils.utm import epsg_for, from_utm, to_utm

logger = logging.getLogger("collector.ships.images")

PHOTO_BUCKET = "https://sentinel-cogs.s3.us-west-2.amazonaws.com"
LAND_BUCKET = "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map"
PROCESS_URL = "https://sh.dataspace.copernicus.eu/process/v1"
HEADERS = {"User-Agent": "Sentinel-Intelligence-Platform/1.0 (self-hosted research)"}
TIMEOUT = aiohttp.ClientTimeout(total=180, sock_read=60)
PARALLEL = 4
RADAR_PIXEL_M = 20
RADAR_MAX_SIDE = 2500
WORLDCOVER_WATER = 80
_SCENE = re.compile(r"/(S2[A-Z]_(\w{5})_(\d{8})_\d+_L2A)/")

# Radar strength as a whole number: 4,000 times the square root of the linear value keeps calm water and steel in 16 bits.
RADAR_SCALE = 4000.0
_EVALSCRIPT = """//VERSION=3
function setup() { return { input: ["VV", "dataMask"], output: { bands: 1, sampleType: "UINT16" } }; }
function evaluatePixel(s) { return [s.dataMask ? Math.max(1, Math.min(65535, Math.round(4000 * Math.sqrt(Math.max(0, s.VV))))) : 0]; }
"""


# The picture could not be read this time.
ImageUnavailable = CopernicusUnavailable


class NotFound(ImageUnavailable):
    """There is no such file."""


@dataclass(frozen=True)
class PhotoScene:
    scene: str
    tile: str
    base: str


@dataclass(frozen=True)
class Grid:
    """Where a window sits on the ground: UTM zone, top-left corner, pixel size and shape."""
    epsg: int
    east: float
    north: float
    pixel_m: float
    rows: int
    cols: int

    def latlon(self, row: float, col: float) -> Tuple[float, float]:
        lat, lon = from_utm(self.east + (col + 0.5) * self.pixel_m, self.north - (row + 0.5) * self.pixel_m, self.epsg)
        return float(lat), float(lon)


def box_on_grid(box: Tuple[float, float, float, float], epsg: int) -> Tuple[float, float, float, float]:
    """(west, south, east, north) in metres of a latitude and longitude box."""
    south, west, north, east = box
    x, y = to_utm(np.array([south, south, north, north]), np.array([west, east, west, east]), epsg)
    return float(x.min()), float(y.min()), float(x.max()), float(y.max())


async def _get(session: aiohttp.ClientSession, url: str, first: Optional[int] = None, size: Optional[int] = None) -> bytes:
    headers = dict(HEADERS)
    if first is not None and size is not None:
        headers["Range"] = f"bytes={first}-{first + size - 1}"
    error: Optional[Exception] = None
    for attempt in range(3):
        try:
            async with session.get(url, headers=headers, timeout=TIMEOUT) as resp:
                if resp.status in (403, 404):
                    raise NotFound(url)
                if resp.status in (200, 206):
                    body = await resp.read()
                    if first is not None and resp.status == 200:
                        body = body[first:first + (size or 0)]
                    return body
                error = ImageUnavailable(f"HTTP {resp.status} for {url}")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            error = exc
        await asyncio.sleep(2 ** attempt)
    raise ImageUnavailable(f"{url}: {error}")


async def read_headers(session: aiohttp.ClientSession, url: str) -> List[TiffImage]:
    size = 65_536
    for _ in range(4):
        data = await _get(session, url, 0, size)
        try:
            return parse_header(data)
        except NeedMoreBytes as more:
            size = max(more.needed, size * 2)
            if size > 8_000_000:
                break
    raise GeoTiffError(f"header too large: {url}")


async def read_window(session: aiohttp.ClientSession, url: str, image: TiffImage, row0: int, row1: int, col0: int, col1: int) -> np.ndarray:
    limit = asyncio.Semaphore(PARALLEL)

    async def one(block: Block) -> Tuple[Block, bytes]:
        async with limit:
            return block, await _get(session, url, block.offset, block.size)

    blocks = dict(await asyncio.gather(*(one(b) for b in blocks_for(image, row0, row1, col0, col1) if b.size)))
    return await asyncio.to_thread(assemble, image, blocks, row0, row1, col0, col1)


# -- Photos -------------------------------------------------------------------

async def list_photos(session: aiohttp.ClientSession, tile: str, since: date, today: Optional[date] = None) -> List[PhotoScene]:
    """The scenes published for one grid square since a day, oldest first."""
    today = today or datetime.now(timezone.utc).date()
    out: List[PhotoScene] = []
    month = date(since.year, since.month, 1)
    while month <= today:
        folder = f"sentinel-s2-l2a-cogs/{int(tile[:2])}/{tile[2]}/{tile[3:]}/{month.year}/{month.month}/"
        page = (await _get(session, f"{PHOTO_BUCKET}/?list-type=2&prefix={folder}&delimiter=/")).decode("utf-8", "replace")
        for name, square, day in sorted(set(_SCENE.findall(page))):
            if square == tile and datetime.strptime(day, "%Y%m%d").date() >= since:
                out.append(PhotoScene(name, tile, f"{PHOTO_BUCKET}/{folder}{name}/"))
        month = (month + timedelta(days=32)).replace(day=1)
    return sorted(out, key=lambda s: (s.scene.split("_")[2], s.scene))


async def photo_time(session: aiohttp.ClientSession, scene: PhotoScene) -> datetime:
    """The moment the picture was taken, from the scene's own record."""
    try:
        stamp = json.loads(await _get(session, f"{scene.base}{scene.scene}.json"))["properties"]["datetime"]
        return datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except (ValueError, KeyError, TypeError) as exc:
        raise ImageUnavailable(f"no time on {scene.scene}: {exc}") from exc


@dataclass
class PhotoWindow:
    """One area of one scene, opened and ready to be read in pieces."""
    scene: PhotoScene
    nir: TiffImage
    scl: TiffImage
    row0: int
    row1: int
    col0: int
    col1: int

    def grid(self, row0: int, row1: int, col0: int, col1: int) -> Grid:
        assert self.nir.origin and self.nir.pixel and self.nir.epsg
        return Grid(self.nir.epsg, self.nir.origin[0] + col0 * self.nir.pixel[0], self.nir.origin[1] - row0 * self.nir.pixel[1],
                    self.nir.pixel[0], row1 - row0, col1 - col0)


async def open_photo(session: aiohttp.ClientSession, scene: PhotoScene, area: ShipArea) -> Optional[PhotoWindow]:
    """None when the area is not on this grid square."""
    nir, scl = await asyncio.gather(read_headers(session, scene.base + "B08.tif"), read_headers(session, scene.base + "SCL.tif"))
    full = nir[0]
    if not full.origin or not full.pixel or not full.epsg or full.width != 2 * scl[0].width:
        raise GeoTiffError(f"unexpected layout in {scene.scene}")
    west, south, east, north = box_on_grid(area.box, full.epsg)
    col0, col1 = int((west - full.origin[0]) // full.pixel[0]), int((east - full.origin[0]) // full.pixel[0]) + 1
    row0, row1 = int((full.origin[1] - north) // full.pixel[1]), int((full.origin[1] - south) // full.pixel[1]) + 1
    row0, col0 = max(0, row0) // 2 * 2, max(0, col0) // 2 * 2
    row1, col1 = min(full.height, row1) // 2 * 2, min(full.width, col1) // 2 * 2
    return PhotoWindow(scene, full, scl[0], row0, row1, col0, col1) if row1 - row0 > 64 and col1 - col0 > 64 else None


async def read_photo(session: aiohttp.ClientSession, window: PhotoWindow, row0: int, row1: int, col0: int, col1: int
                     ) -> Tuple[Optional[np.ndarray], np.ndarray]:
    """(near infrared, class map on the same grid). The large band is not fetched where there is no water to search."""
    half = await read_window(session, window.scene.base + "SCL.tif", window.scl, row0 // 2, row1 // 2, col0 // 2, col1 // 2)
    scl = np.repeat(np.repeat(half, 2, 0), 2, 1)
    if (half == 6).mean() < 0.005:
        return None, scl
    return await read_window(session, window.scene.base + "B08.tif", window.nir, row0, row1, col0, col1), scl


# -- Land ---------------------------------------------------------------------

_land_headers: Dict[str, Optional[List[TiffImage]]] = {}


def _land_name(lat: int, lon: int) -> str:
    return f"{'N' if lat >= 0 else 'S'}{abs(lat):02d}{'E' if lon >= 0 else 'W'}{abs(lon):03d}"


async def read_land(session: aiohttp.ClientSession, grid: Grid) -> np.ndarray:
    """Dry ground on a window's own grid, from the map's 40 m copy. A square the map does not publish is open sea."""
    rows, cols = np.arange(0, grid.rows, 2), np.arange(0, grid.cols, 2)
    north, east = np.meshgrid(grid.north - (rows + 1) * grid.pixel_m, grid.east + (cols + 1) * grid.pixel_m, indexing="ij")
    lat, lon = await asyncio.to_thread(from_utm, east, north, grid.epsg)
    dry = np.zeros(lat.shape, dtype=bool)
    corners = {(int(a // 3) * 3, int(o // 3) * 3) for a in (lat.min(), lat.max()) for o in (lon.min(), lon.max())}
    for south, west in corners:
        name = _land_name(south, west)
        url = f"{LAND_BUCKET}/ESA_WorldCover_10m_2021_v200_{name}_Map.tif"
        if name not in _land_headers:
            try:
                _land_headers[name] = await read_headers(session, url)
            except NotFound:
                _land_headers[name] = None
        images = _land_headers[name]
        here = (lat >= south) & (lat < south + 3) & (lon >= west) & (lon < west + 3)
        if images is None or not here.any():
            continue
        level = images[2] if len(images) > 2 else images[0]
        r = np.clip(((south + 3 - lat[here]) / 3 * level.height).astype(int), 0, level.height - 1)
        c = np.clip(((lon[here] - west) / 3 * level.width).astype(int), 0, level.width - 1)
        r0, c0 = int(r.min()), int(c.min())
        part = await read_window(session, url, level, r0, int(r.max()) + 1, c0, int(c.max()) + 1)
        kind = part[r - r0, c - c0]
        dry[here] = (kind != WORLDCOVER_WATER) & (kind != 0)
    return np.repeat(np.repeat(dry, 2, 0), 2, 1)[:grid.rows, :grid.cols]


# -- Radar --------------------------------------------------------------------

def radar_grids(area: ShipArea) -> List[Grid]:
    """The area cut into pictures no larger than one request may ask for."""
    epsg = epsg_for((area.box[0] + area.box[2]) / 2, (area.box[1] + area.box[3]) / 2)
    west, south, east, north = box_on_grid(area.box, epsg)
    side = RADAR_MAX_SIDE * RADAR_PIXEL_M
    out = []
    y = north
    while y > south + 1000:
        x = west
        while x < east - 1000:
            out.append(Grid(epsg, x, y, RADAR_PIXEL_M, int(min(side, y - south) // RADAR_PIXEL_M), int(min(side, east - x) // RADAR_PIXEL_M)))
            x += side
        y -= side
    return out


def radar_units(area: ShipArea) -> float:
    """What one pass over the area costs: a third of a unit per 512 x 512 pixels and band, doubled for straightening the picture."""
    return sum(g.rows * g.cols for g in radar_grids(area)) / 512**2 / 3 * 2


async def read_radar(session: aiohttp.ClientSession, login: RadarLogin, grid: Grid, seen: RadarPass) -> np.ndarray:
    """One picture of one pass as whole numbers; 0 where the satellite did not look."""
    bounds = [grid.east, grid.north - grid.rows * RADAR_PIXEL_M, grid.east + grid.cols * RADAR_PIXEL_M, grid.north]
    span = {"from": f"{seen.seen_at - timedelta(minutes=1):%Y-%m-%dT%H:%M:%SZ}", "to": f"{seen.until + timedelta(minutes=1):%Y-%m-%dT%H:%M:%SZ}"}
    body = {
        "input": {
            "bounds": {"bbox": bounds, "properties": {"crs": f"http://www.opengis.net/def/crs/EPSG/0/{grid.epsg}"}},
            "data": [{"type": "sentinel-1-grd", "dataFilter": {"timeRange": span, "polarization": "DV", "acquisitionMode": "IW"},
                      "processing": {"orthorectify": "true", "backCoeff": "SIGMA0_ELLIPSOID"}}],
        },
        "output": {"width": grid.cols, "height": grid.rows, "responses": [{"identifier": "default", "format": {"type": "image/tiff"}}]},
        "evalscript": _EVALSCRIPT,
    }
    headers = {**await login.header(session), "Accept": "image/tiff"}
    async with session.post(PROCESS_URL, json=body, headers=headers, timeout=TIMEOUT) as resp:
        if resp.status != 200:
            raise ImageUnavailable(f"radar picture: HTTP {resp.status} {(await resp.text())[:200]}")
        data = await resp.read()

    def decode() -> np.ndarray:
        image = parse_header(data)[0]
        blocks = {b: data[b.offset:b.offset + b.size] for b in blocks_for(image, 0, image.height, 0, image.width)}
        return assemble(image, blocks, 0, image.height, 0, image.width)

    return await asyncio.to_thread(decode)


__all__ = ["Grid", "ImageUnavailable", "NotFound", "PhotoScene", "PhotoWindow", "RADAR_SCALE", "RadarLogin", "RadarPass", "box_on_grid",
           "list_passes", "list_photos", "open_photo", "photo_time", "radar_grids", "radar_units", "read_headers", "read_land",
           "read_photo", "read_radar", "read_window"]
