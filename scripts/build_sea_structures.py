"""
scripts/build_sea_structures.py

Draws the map of fixed structures at sea that radar would take for ships: jetties, loading terminals, breakwaters, small islands and
platforms. The land map the ship collector uses has no jetties and is from 2021.

A ship is somewhere else the next month; a jetty is not. For each satellite square of each area the clearest photo of every month of the
past year is read at 20 m, and a spot that stands out from the water in nearly all of them is a structure. Ground next to the coast is left
out, because the collector does not search there. Everything read is free and public.

  python scripts/build_sea_structures.py hormuz fujairah        some areas, the others stay as they are in the file
  python scripts/build_sea_structures.py                        all of them
Writes shared/data/sea_structures.json. Run by hand, about once a year or when a new terminal opens.
"""
import argparse
import asyncio
import json
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "services" / "collector-ships")]

import aiohttp                                              # noqa: E402
import numpy as np                                          # noqa: E402

import ship_images as images                                # noqa: E402
from shared.utils import ship_detect as sd                  # noqa: E402
from shared.utils.sea_structures import CELL_M, DATA, pack  # noqa: E402
from shared.utils.ship_areas import AREAS, BY_KEY, ShipArea  # noqa: E402
from shared.utils.utm import epsg_for, from_utm, to_utm  # noqa: E402

PIXEL_M = 20.0
SCENES = 9
# A spot must have been seen this often without cloud, and stand out nearly every time.
MIN_LOOKS = 5
MIN_SHARE = 0.85
MIN_RISE = 200.0
CLOUD_CLASSES = (8, 9, 10)


async def clearest_by_month(session: aiohttp.ClientSession, tile: str, today: date) -> List[images.PhotoScene]:
    """The least cloudy scene of each of the last twelve months, clearest first."""
    gate = asyncio.Semaphore(8)

    async def cloud(scene: images.PhotoScene) -> Tuple[float, images.PhotoScene]:
        async with gate:
            try:
                props = json.loads(await images._get(session, f"{scene.base}{scene.scene}.json"))["properties"]
                # A square cut by the edge of the satellite's track has little in it.
                return float(props["eo:cloud_cover"]) + float(props.get("s2:nodata_pixel_percentage") or 0), scene
            except (images.ImageUnavailable, KeyError, ValueError) as exc:
                print(f"  {scene.scene}: no record ({type(exc).__name__})")
                return 999.0, scene

    best: Dict[str, Tuple[float, images.PhotoScene]] = {}
    for score, scene in await asyncio.gather(*[cloud(s) for s in await images.list_photos(session, tile, today - timedelta(days=360), today)]):
        month = scene.scene.split("_")[2][:6]
        if score < 60 and (month not in best or score < best[month][0]):
            best[month] = (score, scene)
    return [scene for _, scene in sorted(best.values(), key=lambda x: x[0])][:SCENES]


async def look(session: aiohttp.ClientSession, scene: images.PhotoScene, area: ShipArea) -> Optional[Tuple[images.Grid, np.ndarray, np.ndarray]]:
    """(grid, could be seen, stands out from the water) for one scene at 20 m."""
    window = await images.open_photo(session, scene, area)
    if window is None:
        return None
    nir = (await images.read_headers(session, scene.base + "B08.tif"))[1]
    r0, r1, c0, c1 = window.row0 // 2, window.row1 // 2, window.col0 // 2, window.col1 // 2
    values, scl = await asyncio.gather(images.read_window(session, scene.base + "B08.tif", nir, r0, r1, c0, c1),
                                       images.read_window(session, scene.base + "SCL.tif", window.scl, r0, r1, c0, c1))

    def work() -> Tuple[np.ndarray, np.ndarray]:
        water = scl == sd.SCL_WATER
        cloud = sd._large_patches(np.isin(scl, CLOUD_CLASSES), PIXEL_M)
        seen = (values > 0) & ~cloud
        v = values.astype("f4")
        clip = 3 * float(np.median(v[water])) if water.any() else 1.0
        return seen, (v - sd._background(v, water, clip, 21) > MIN_RISE) & seen

    seen, out = await asyncio.to_thread(work)
    assert window.nir.origin and window.nir.epsg
    grid = images.Grid(window.nir.epsg, window.nir.origin[0] + c0 * PIXEL_M, window.nir.origin[1] - r0 * PIXEL_M, PIXEL_M, r1 - r0, c1 - c0)
    return grid, seen, out


async def structures(session: aiohttp.ClientSession, area: ShipArea, today: date) -> Dict[str, object]:
    epsg = epsg_for((area.box[0] + area.box[2]) / 2, (area.box[1] + area.box[3]) / 2)       # as radar_grids does
    cells: Set[Tuple[int, int]] = set()
    for tile in area.tiles:
        looks = [x for x in [await look(session, s, area) for s in await clearest_by_month(session, tile, today)] if x]
        if not looks:
            print(f"{area.key} {tile}: no photo, nothing drawn")
            continue
        grid = looks[0][0]
        seen, out = sum(x[1].astype(int) for x in looks), sum(x[2].astype(int) for x in looks)
        fixed = (seen >= MIN_LOOKS) & (out >= MIN_SHARE * seen)
        # What the collector never searches is not needed here.
        fixed &= sd.radar_water(await images.read_land(session, grid), np.ones(fixed.shape, bool), PIXEL_M)
        lat, lon = from_utm(grid.east + (np.nonzero(fixed)[1] + 0.5) * PIXEL_M, grid.north - (np.nonzero(fixed)[0] + 0.5) * PIXEL_M, grid.epsg)
        east, north = to_utm(lat, lon, epsg)
        cells |= set(zip((north // CELL_M).astype(int).tolist(), (east // CELL_M).astype(int).tolist()))
        print(f"{area.key} {tile}: {len(looks)} photos, {int((seen >= MIN_LOOKS).mean() * 100)}% seen often enough, {int(fixed.sum())} spots")
    return {"epsg": epsg, "runs": pack(cells)}


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("areas", nargs="*", metavar="area")
    parser.add_argument("--out", type=Path, default=DATA)
    args = parser.parse_args()
    today = date.today()
    held = json.loads(args.out.read_text()) if args.out.exists() else {}
    async with aiohttp.ClientSession(trust_env=True) as session:
        for area in [BY_KEY[k] for k in args.areas] or AREAS:
            held[area.key] = await structures(session, area, today)
            args.out.write_text(json.dumps(held, separators=(",", ":"), sort_keys=True) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
