"""
services/collector-ships/remeasure_radar.py

Reads stored radar passes again, once, after the three fixes of 26 December 2026. Lengths stored before them hold about 50 m of glare, and one
ship in nine, mostly the largest, was left out because of it, while jetties, breakwaters and an island were counted as ships. Passes read before and after would not compare: the change would look like more
traffic. The pictures were not kept, so each pass is asked for again and booked against the monthly allowance (about 190 units for one pass
over every area). Stored ships keep their labels and names and get new lengths and widths; missing ships are added;
structures are marked as fixed and leave the counts. Nothing is deleted.

  python services/collector-ships/remeasure_radar.py --area hormuz            what would change
  python services/collector-ships/remeasure_radar.py --area hormuz --apply    write it
  python services/collector-ships/remeasure_radar.py --area hormuz --undo     put back what was there before the first --apply
Without --area it does every area. Stop collector-ships first: two readers together need more memory than its limit.
"""
import argparse
import asyncio
from datetime import datetime, timedelta, timezone

from main import RADAR_DAYS, ShipWatch                      # first: it sets the import path

import aiohttp                                              # noqa: E402

import ship_images as images                                # noqa: E402
from ship_sources import ShipSources                        # noqa: E402
from ship_store import ShipStore                            # noqa: E402
from shared.db import get_redis, get_timescale              # noqa: E402
from shared.utils.ship_areas import AREAS, BY_KEY           # noqa: E402


async def remeasure(watch: ShipWatch, area_key: str, apply: bool) -> None:
    area, now = BY_KEY[area_key], datetime.now(timezone.utc)
    assert watch.login is not None
    held = {r["scene"] for r in await watch.store.db.query(
        "SELECT scene FROM ship_passes WHERE area = $1 AND source = 'radar' AND status IN ('done', 'cloudy')", area_key)}
    for seen in await images.list_passes(watch.session, watch.login, area.box, now - timedelta(days=RADAR_DAYS + 1), now):
        if seen.scene not in held:
            continue
        if not await watch.afford(area):
            print(f"{area_key}: the month's allowance is used, stopped")
            return
        try:
            found, share, structures = await watch.see_radar(area, seen)
            if apply:
                await watch.store.keep_pass(seen.scene, area_key)
            changed, missing, built = await watch.store.remeasure_pass(seen.scene, area_key, found, structures, apply)
            if apply and missing:
                await watch.store.save_pass(seen.scene, area_key, "radar", seen.seen_at, share, missing, await watch.store.tracker_live(seen.seen_at),
                                            adding_to=built)
            print(f"{area_key} {seen.seen_at:%d %b %H:%M} UTC:", changed)
        except Exception as exc:
            print(f"{area_key} {seen.scene}: FAILED, run it again: {type(exc).__name__}: {exc}")
        held.discard(seen.scene)
    if held:
        print(f"{area_key}: {len(held)} older passes can no longer be asked for and stay as they are")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--area", choices=sorted(BY_KEY))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--undo", action="store_true")
    args = parser.parse_args()
    redis_client, db = await get_redis(), await get_timescale()
    store = ShipStore(db)
    areas = [args.area] if args.area else [a.key for a in sorted(AREAS, key=lambda a: a.priority)]
    if args.undo:
        for key in areas:
            await store.undo_remeasure(key)
        print("Put back.")
        return
    async with aiohttp.ClientSession(trust_env=True) as session:
        watch = ShipWatch(store, ShipSources(db, redis_client, store), redis_client, session)
        if watch.login is None:
            raise SystemExit("CDSE_CLIENT_ID and CDSE_CLIENT_SECRET are not set.")
        for key in areas:
            await remeasure(watch, key, args.apply)
    print("Written." if args.apply else "Nothing written. Add --apply to write.")


if __name__ == "__main__":
    asyncio.run(main())
