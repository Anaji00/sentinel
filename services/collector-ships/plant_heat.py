"""
services/collector-ships/plant_heat.py

Counts the flames at the gas plants on the place pages in each new clear Sentinel-2 pass (shared/utils/plant_heat.py says what is counted) and
keeps a picture of the newest one. About 2 MB per pass, no account. Display only: no event, alert or model reads these rows.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime
from typing import Any, Optional, Tuple

import aiohttp
import numpy as np

import ship_images as images
from shared.utils import plant_heat as heat
from shared.utils.altdata_feed import run_feed

logger = logging.getLogger("collector.ships.plant_heat")

SCALE = 10_000.0                                         # stored whole numbers to reflectance
GRID_SIDE = 5490                                         # a tile's 20 m bands

_KNOWN_SQL = "SELECT day FROM plant_heat WHERE plant = $1"
_SAVE_SQL = """
    INSERT INTO plant_heat (plant, day, scene, lit, steady, seen_at, picture) VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (plant, day) DO NOTHING
"""
_ONE_PICTURE_SQL = """
    UPDATE plant_heat SET picture = NULL WHERE plant = $1 AND picture IS NOT NULL
    AND day < (SELECT max(day) FROM plant_heat WHERE plant = $1 AND picture IS NOT NULL)
"""


def scene_day(scene: images.PhotoScene) -> date:
    return datetime.strptime(scene.scene.split("_")[2], "%Y%m%d").date()


async def _band(session: aiohttp.ClientSession, scene: images.PhotoScene, band: str, plant: heat.Plant) -> np.ndarray:
    url = f"{scene.base}{band}.tif"
    full = (await images.read_headers(session, url))[0]
    if full.width != GRID_SIDE:
        raise images.ImageUnavailable(f"{band} of {scene.scene} is {full.width} pixels wide, not {GRID_SIDE}")
    return await images.read_window(session, url, full, plant.row, plant.row + plant.height, plant.col, plant.col + plant.width)


async def read_pass(session: aiohttp.ClientSession, scene: images.PhotoScene, plant: heat.Plant) -> Optional[Tuple[int, bytes]]:
    """(spots burning, picture), or None under cloud or at the edge of the pass."""
    if not heat.is_clear(await _band(session, scene, "SCL", plant)):
        return None
    b8a, b11, b12 = [band / SCALE for band in await asyncio.gather(*(_band(session, scene, name, plant) for name in ("B8A", "B11", "B12")))]
    lit = heat.lit_spots(plant, heat.hot_mask(b8a, b11, b12))
    return len(lit), await asyncio.to_thread(heat.picture, plant, b8a, b11, b12, lit)


async def sync(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    """Passes since the newest one stored. The first run starts at the last pass that came with the code, so there is a picture to show."""
    added, clouded, newest, problems = 0, 0, None, []
    for key, plant in heat.plants().items():
        try:
            known = {r["day"] for r in await db.query(_KNOWN_SQL, key) or []}
            since = max(known) if known else max(plant.history)
            for scene in await images.list_photos(session, plant.tile, since, today):
                day = scene_day(scene)
                if day in known:
                    continue
                seen = await read_pass(session, scene, plant)
                if seen is None:
                    clouded += 1
                    continue
                await db.execute(_SAVE_SQL, key, day, scene.scene, seen[0], len(plant.spots), await images.photo_time(session, scene), seen[1])
                known.add(day)
                added, newest = added + 1, max(day, newest or day)
                logger.info("%s on %s: %d of %d flare spots burning", plant.name, day, seen[0], len(plant.spots))
            await db.execute(_ONE_PICTURE_SQL, key)
        except Exception as e:
            # The other plant is still read. The failure is raised below, so the feed is recorded as failed.
            problems.append(f"{plant.name}: {type(e).__name__}: {e}")
    if problems:
        raise images.ImageUnavailable("; ".join(problems))
    return added, newest, f"{clouded} passes under cloud"


async def read_plants(session: aiohttp.ClientSession, db: Any) -> None:
    await run_feed(heat.FEED, sync, session, db)


__all__ = ["read_pass", "read_plants", "scene_day", "sync"]
