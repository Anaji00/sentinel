"""
services/collector-ships/main.py

Sees and names ships where our own AIS hears nothing: Hormuz, Fujairah, Kharg, Bab el-Mandeb and ten more.

Until December 2026 the platform had one source for the strait of Hormuz, radar brightness in 18 km squares, and no ship in it. This
service reads the satellite pictures themselves, finds each hull, measures it and gives it a label; keeps a register of every ship with a
name; joins the two where only one ship fits; and marks the ships that matter, each mark with its source.

  photos     every 30 minutes, any new Sentinel-2 scene (free, about five hours old, daylight and clear sky)
  radar      every hour, any new Sentinel-1 pass (cloud and night; needs the Copernicus login collector-sar uses)
  tracker    every 30 minutes, names from a public tracker (off until SHIP_TRACKER_ENABLED=1)
  register   every 6 hours, our own AIS ships and all marks
  presence   every 6 hours, who was heard in each area by day, about four days late (off until GFW_API_TOKEN is set)
  plants     every 6 hours, flames at two gas plants in the same photos (plant_heat.py)

Each pass also records how many large hulls it saw against how many ships reported a position there. That count is a record only: this
service publishes nothing to Kafka and raises no alert.
"""

import asyncio
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Awaitable, Callable, Dict, List, Optional, Tuple

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
load_dotenv(ROOT / ".env")

import aiohttp                                              # noqa: E402
import numpy as np                                          # noqa: E402

import plant_heat                                           # noqa: E402
import ship_images as images                                # noqa: E402
from ship_presence_reader import PresenceReader, token      # noqa: E402
from ship_sources import ShipSources, switched_on           # noqa: E402
from ship_store import Found, ShipStore                     # noqa: E402
from shared.db import get_redis, get_timescale              # noqa: E402
from shared.utils import tracker_watch                      # noqa: E402
from shared.utils.collector_metrics import for_service as _collector_metrics  # noqa: E402
from shared.utils.heartbeat import start_heartbeat_task     # noqa: E402
from shared.utils.logging import setup_sentinel_logging     # noqa: E402
from shared.utils.quiet_failures import swallowed           # noqa: E402
from shared.utils.sea_structures import structure_map      # noqa: E402
from shared.utils.ship_incidents import SWITCH              # noqa: E402
from shared.utils.ship_areas import AREAS, ShipArea         # noqa: E402
from shared.utils.ship_detect import picture, scan_photo, scan_radar  # noqa: E402

logger = setup_sentinel_logging("collector.ships", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

SERVICE = "collector-ships"
PHOTO_EVERY_SEC = 1800
RADAR_EVERY_SEC = 3600
TRACKER_EVERY_SEC = 1800
REGISTER_EVERY_SEC = 6 * 3600
PLANTS_EVERY_SEC = 6 * 3600
PRESENCE_EVERY_SEC = 6 * 3600
# How far back the first run reads. A jetty is told from a ship by being there on every pass, so the history is needed at the start.
PHOTO_DAYS = 30
RADAR_DAYS = 12
# Read in squares of this many pixels with a margin: a whole scene would take 1.5 GB, a square takes about 100 MB.
SQUARE = 1536
MARGIN = 64
# Grid squares of one flyover can be published hours apart; after this the pass is read with what is there.
WAIT_FOR_TILES = timedelta(hours=18)
# Copernicus gives 10,000 units a month. By an area's priority, where it stops for the month: the Taiwan Strait first, Hormuz and its neighbours
# last, with at least 3,000 units no other area can touch. They use about 1,900.
# A usual month is about 3,150 for the older areas and 600 for the strait, so 4,500 lasts a whole month; only an extra re-measure would end it early.
RADAR_UNITS = {1: 8000.0, 2: 5000.0, 3: 5000.0, 4: 4500.0}
RADAR_UNITS_KEY = "sentinel:ships:radar_units:{month}"

Loop = Callable[[], Awaitable[None]]


def group_photos(scenes: List[images.PhotoScene]) -> Dict[str, List[images.PhotoScene]]:
    """Scenes of one flyover together: the same satellite on the same day, whichever grid squares it crossed."""
    out: Dict[str, List[images.PhotoScene]] = {}
    for s in scenes:
        satellite, _tile, day, *_ = s.scene.split("_")
        out.setdefault(f"{satellite}_{day}", []).append(s)
    return out


def without_repeats(found: List[Found]) -> List[Found]:
    """Neighbouring grid squares overlap by 10 km, and a ship in the overlap is in both. The longer reading is kept."""
    kept: List[Found] = []
    for f in sorted(found, key=lambda x: -x.hull.length_m):
        if all(abs(f.lat - k.lat) > 0.001 or abs(f.lon - k.lon) > 0.0012 for k in kept):
            kept.append(f)
    return kept


class ShipWatch:
    def __init__(self, store: ShipStore, sources: ShipSources, redis_client, session: aiohttp.ClientSession):
        self.store, self.sources, self.session = store, sources, session
        self.raw = getattr(redis_client, "raw", redis_client)
        client_id, secret = os.getenv("CDSE_CLIENT_ID", "").strip(), os.getenv("CDSE_CLIENT_SECRET", "").strip()
        self.login: Optional[images.RadarLogin] = images.RadarLogin(client_id, secret) if client_id and secret else None
        self._sea_m2: Dict[str, float] = {}
        # Two pictures in memory at once would double what this service needs.
        self._reading = asyncio.Lock()

    async def _share(self, area: ShipArea, searched_m2: float) -> float:
        """How much of the area's sea a pass could search. A flyover that crossed only one side of it must not pass for a full look."""
        if area.key not in self._sea_m2:
            dry = [(await images.read_land(self.session, g), g.pixel_m) for g in images.radar_grids(area)]
            self._sea_m2[area.key] = float(sum((~land).sum() * pixel**2 for land, pixel in dry))
        return min(1.0, searched_m2 / max(self._sea_m2[area.key], 1.0))

    # -- Photos -----------------------------------------------------------------

    async def _read_photo(self, scene: images.PhotoScene, area: ShipArea) -> Tuple[List[Found], float]:
        """(ships, square metres searched) in one scene."""
        window = await images.open_photo(self.session, scene, area)
        found: List[Found] = []
        searched = 0
        if window is None:
            return found, 0.0
        for row in range(window.row0, window.row1, SQUARE):
            for col in range(window.col0, window.col1, SQUARE):
                r0, r1 = max(window.row0, row - MARGIN), min(window.row1, row + SQUARE + MARGIN)
                c0, c1 = max(window.col0, col - MARGIN), min(window.col1, col + SQUARE + MARGIN)
                nir, scl = await images.read_photo(self.session, window, r0, r1, c0, c1)
                grid = window.grid(r0, r1, c0, c1)
                land = await images.read_land(self.session, grid)
                if nir is None:
                    continue
                scan = await asyncio.to_thread(scan_photo, nir, scl, land)
                searched += scan.searched
                for h in scan.hulls:
                    if row <= h.row + r0 < row + SQUARE and col <= h.col + c0 < col + SQUARE:
                        found.append(Found(h, *grid.latlon(h.row, h.col), picture(nir, h.row, h.col)))
        return found, searched * 100.0

    async def read_photos(self) -> None:
        since = (datetime.now(timezone.utc) - timedelta(days=PHOTO_DAYS)).date()
        for area in sorted(AREAS, key=lambda a: a.priority):
            try:
                listed: List[images.PhotoScene] = []
                for tile in area.tiles:
                    listed += await images.list_photos(self.session, tile, since)
            except Exception as exc:
                swallowed("collector.ships.list_photos", exc, logger, detail=area.key)
                continue
            passes = group_photos(listed)
            done = await self.store.finished(list(passes), area.key)
            for key in sorted(passes, key=lambda k: k.split("_")[1]):
                if done.get(key):
                    continue
                scenes = passes[key]
                missing = set(area.tiles) - {s.tile for s in scenes}
                day = datetime.strptime(key.split("_")[1], "%Y%m%d").replace(tzinfo=timezone.utc)
                if missing and datetime.now(timezone.utc) - day < WAIT_FOR_TILES:
                    continue
                await self._one_photo_pass(key, area, scenes)

    async def _one_photo_pass(self, key: str, area: ShipArea, scenes: List[images.PhotoScene]) -> None:
        try:
            found: List[Found] = []
            searched = 0.0
            async with self._reading:
                for scene in scenes:
                    more, metres = await self._read_photo(scene, area)
                    found, searched = found + more, searched + metres
                share = await self._share(area, searched)
            seen_at = await images.photo_time(self.session, scenes[0])
            result = await self.store.save_pass(key, area.key, "photo", seen_at, share, without_repeats(found),
                                                await self.store.tracker_live(seen_at))
            _collector_metrics(SERVICE).ingested()
            logger.info("%s photo %s: %s", area.name, key, result)
        except Exception as exc:
            swallowed("collector.ships.photo_pass", exc, logger, detail=f"{area.key} {key}")
            _collector_metrics(SERVICE).rejected("photo_pass")
            await self.store.fail_pass(key, area.key, "photo", f"{type(exc).__name__}: {exc}")

    # -- Radar ------------------------------------------------------------------

    async def afford(self, area: ShipArea) -> bool:
        """Book one pass against the month's allowance. Booked before the request: a failed request may still have been charged."""
        key = RADAR_UNITS_KEY.format(month=datetime.now(timezone.utc).strftime("%Y-%m"))
        cost = images.radar_units(area)
        used = float(await self.raw.get(key) or 0)
        if used + cost > RADAR_UNITS[area.priority]:
            return False
        await self.raw.incrbyfloat(key, cost)
        await self.raw.expire(key, 40 * 86400)
        return True

    async def read_radar(self) -> None:
        if self.login is None:
            return
        now = datetime.now(timezone.utc)
        for area in sorted(AREAS, key=lambda a: a.priority):
            try:
                passes = await images.list_passes(self.session, self.login, area.box, now - timedelta(days=RADAR_DAYS), now)
            except Exception as exc:
                swallowed("collector.ships.list_radar", exc, logger, detail=area.key)
                continue
            done = await self.store.finished([p.scene for p in passes], area.key)
            for seen in passes:
                if done.get(seen.scene):
                    continue
                if not await self.afford(area):
                    logger.info("%s: radar pass %s left, the month's allowance for it is used.", area.name, seen.scene)
                    break
                if not await self._one_radar_pass(area, seen):
                    return                    # a refusal is likely to be the same for every pass, and each try is booked

    async def see_radar(self, area: ShipArea, seen: images.RadarPass) -> Tuple[List[Found], float, List[Tuple[float, float]]]:
        """Every hull in one radar pass, how much of the area's sea it could search, and where it saw a jetty or an island instead."""
        assert self.login is not None
        found: List[Found] = []
        structures: List[Tuple[float, float]] = []
        searched = 0.0
        async with self._reading:
            for grid in images.radar_grids(area):
                numbers = await images.read_radar(self.session, self.login, grid, seen)
                if not numbers.any():
                    continue
                land = await images.read_land(self.session, grid)
                level = numbers.astype("f4") / images.RADAR_SCALE
                built = await asyncio.to_thread(structure_map, area.key, grid.epsg, grid.east, grid.north, grid.pixel_m, grid.rows, grid.cols)
                scan = await asyncio.to_thread(scan_radar, level * level, numbers > 0, land, grid.pixel_m, built)
                structures += [grid.latlon(h.row, h.col) for h in scan.structures]
                searched += scan.searched * grid.pixel_m**2
                found += [Found(h, *grid.latlon(h.row, h.col), picture(np.minimum(level, 3), h.row, h.col)) for h in scan.hulls]
            share = await self._share(area, searched)
        return without_repeats(found), share, structures

    async def _one_radar_pass(self, area: ShipArea, seen: images.RadarPass) -> bool:
        try:
            found, share, _structures = await self.see_radar(area, seen)
            result = await self.store.save_pass(seen.scene, area.key, "radar", seen.seen_at, share, found,
                                                await self.store.tracker_live(seen.seen_at))
            _collector_metrics(SERVICE).ingested()
            logger.info("%s radar %s: %s", area.name, seen.scene, result)
            return True
        except Exception as exc:
            swallowed("collector.ships.radar_pass", exc, logger, detail=f"{area.key} {seen.scene}")
            _collector_metrics(SERVICE).rejected("radar_pass")
            await self.store.fail_pass(seen.scene, area.key, "radar", f"{type(exc).__name__}: {exc}")
            return False

    # -- Names and marks --------------------------------------------------------

    async def read_reports(self) -> None:
        own = await self.sources.read_own_ais()
        seen = await self.sources.read_tracker() if switched_on(SWITCH) else None
        if seen is None:
            await tracker_watch.switched_off(self.raw)
        logger.info("Ship reports: %d from our own AIS, tracker %s", own, seen or "off")

    async def update_register(self) -> None:
        copied = await self.sources.copy_registry()
        marks = await self.sources.refresh_marks()
        await self.store.tidy()
        logger.info("Ship register: %d ships added or changed, marks %s", copied, marks)


async def repeat(name: str, every: float, job: Loop) -> None:
    """Run a job for ever; a failed round is counted and the next one still comes."""
    while True:
        try:
            await job()
        except Exception as exc:
            swallowed(f"collector.ships.{name}", exc, logger)
            _collector_metrics(SERVICE).rejected(name)
        await asyncio.sleep(every)


async def main() -> None:
    logger.info("Starting ship collector")
    redis_client = await get_redis()
    db = await get_timescale()
    store = ShipStore(db)
    sources = ShipSources(db, redis_client, store)
    await _collector_metrics(SERVICE).start(redis_client)
    async with aiohttp.ClientSession(trust_env=True) as session:
        watch = ShipWatch(store, sources, redis_client, session)
        if watch.login is None:
            logger.info("Radar is off: CDSE_CLIENT_ID and CDSE_CLIENT_SECRET are not set. Photos and the register run without them.")
        if not token():
            logger.info("Global Fishing Watch is off: GFW_API_TOKEN is not set.")
        jobs = [asyncio.create_task(start_heartbeat_task(redis_client, SERVICE))]
        # The names first: a photo read before them would show every ship as unknown.
        for name, every, job in (("register", REGISTER_EVERY_SEC, watch.update_register), ("reports", TRACKER_EVERY_SEC, watch.read_reports)):
            try:
                await job()
            except Exception as exc:
                swallowed(f"collector.ships.{name}", exc, logger)
        jobs += [asyncio.create_task(repeat("photos", PHOTO_EVERY_SEC, watch.read_photos)),
                 asyncio.create_task(repeat("plants", PLANTS_EVERY_SEC, partial(plant_heat.read_plants, session, db))),
                 asyncio.create_task(repeat("presence", PRESENCE_EVERY_SEC, PresenceReader(session, db, sources).read)),
                 asyncio.create_task(repeat("radar", RADAR_EVERY_SEC, watch.read_radar)),
                 asyncio.create_task(_after(TRACKER_EVERY_SEC, repeat("reports", TRACKER_EVERY_SEC, watch.read_reports))),
                 asyncio.create_task(_after(REGISTER_EVERY_SEC, repeat("register", REGISTER_EVERY_SEC, watch.update_register)))]
        await asyncio.gather(*jobs)


async def _after(seconds: float, job: Awaitable[None]) -> None:
    await asyncio.sleep(seconds)
    await job


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())
