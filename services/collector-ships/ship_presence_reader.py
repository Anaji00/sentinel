"""
services/collector-ships/ship_presence_reader.py

Which ships were heard in each area each day, from Global Fishing Watch (shared/utils/ship_presence.py). Idle until GFW_API_TOKEN is set;
the token is free for non-commercial use: https://globalfishingwatch.org/our-apis/tokens. A record for the ship pages: no alert reads it.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, timezone
from typing import Any, Dict, List

import aiohttp

from ship_store import Ship, unreadable
from shared.utils import ship_presence as sp
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import swallowed
from shared.utils.ship_areas import AREAS, ShipArea

logger = logging.getLogger("collector.ships.presence")

TOKEN = "GFW_API_TOKEN"
REPORT_URL = os.getenv("GFW_REPORT_URL", "https://gateway.api.globalfishingwatch.org/v3/4wings/report")
# The service itself stops a report at 100 seconds.
TIMEOUT = aiohttp.ClientTimeout(total=120)
SERVICE = "collector-ships"
KEEP_DAYS = 400


class Refused(Exception):
    """The token was refused, or the account may not ask for more now: no other request will do better."""


def token() -> str:
    """The saved token, or nothing while .env still holds a placeholder."""
    value = os.getenv(TOKEN, "").strip()
    return "" if value.startswith("your_") or value.lower() in {"changeme", "placeholder"} else value


class PresenceReader:
    def __init__(self, session: aiohttp.ClientSession, db: Any, sources: Any):
        self.session, self.db, self.sources = session, db, sources

    async def read(self) -> None:
        """Every area's missing days, newest first. One request at a time: the service allows no more."""
        if not token():
            return
        today = datetime.now(timezone.utc).date()
        imos = await self.sources.imo_by_mmsi()
        for area in sorted(AREAS, key=lambda a: a.priority):
            rows = await self.db.query("SELECT day::text AS day FROM ship_presence_days WHERE area = $1", area.key)
            for first, last in sp.days_to_read((date.fromisoformat(r["day"]) for r in rows), today):
                try:
                    heard, bad = sp.read_report(await self._ask(area, first, last), first, last, imos)
                    if bad:
                        unreadable("presence", f"{bad} lines, {area.key} {first}")
                    await self._save(area, heard, sp.finished_days(heard, first, last, today))
                except Refused as exc:
                    swallowed("collector.ships.presence", exc, logger, detail=str(exc), variant="refused")
                    _collector_metrics(SERVICE).rejected("presence")
                    return
                except Exception as exc:
                    # The next round asks again. An area whose report times out must not cost the others theirs.
                    swallowed("collector.ships.presence", exc, logger, detail=f"{area.key} {first}")
                    _collector_metrics(SERVICE).rejected("presence")
                    break
                _collector_metrics(SERVICE).ingested()
                logger.info("%s: %d ships heard by day, %s to %s", area.name, len(heard), first, last)
        await self.db.execute("DELETE FROM ship_presence WHERE day < CURRENT_DATE - $1::int", KEEP_DAYS)

    async def _ask(self, area: ShipArea, first: date, last: date) -> Any:
        params, body = sp.report_request(area.box, first, last)
        async with self.session.post(REPORT_URL, params=params, json=body, headers={"Authorization": f"Bearer {token()}"},
                                     timeout=TIMEOUT) as resp:
            if resp.status in (401, 403, 429):
                raise Refused(f"Global Fishing Watch answered {resp.status}")
            resp.raise_for_status()
            return await resp.json(content_type=None)

    async def _save(self, area: ShipArea, heard: List[sp.Heard], days: Dict[date, int]) -> None:
        """The ships, who was there, and which days are finished: all of it or none of it."""
        newest = {h.ship_key: h for h in sorted(heard, key=lambda h: h.day)}
        have = {r["ship_key"]: r for r in await self.db.query(
            "SELECT ship_key, name, vessel_type, flag FROM ship_register WHERE ship_key = ANY($1)", list(newest))}
        # What we already hold about a ship comes from sources that name it better: only the blanks are filled.
        ships = [Ship(k, h.imo, h.mmsi, name=_blank(have, k, "name", h.name), vessel_type=_blank(have, k, "vessel_type", h.vessel_type),
                      flag=_blank(have, k, "flag", h.flag)) for k, h in newest.items()]
        await self.sources.store.save_ships(ships)
        # A ship filed under its radio number while its hull number was not known.
        filed = {r["ship_key"] for r in await self.db.query(
            "SELECT ship_key FROM ship_register WHERE ship_key = ANY($1)", [f"MMSI:{h.mmsi}" for h in newest.values() if h.imo and h.mmsi])}
        await self.sources.store.rename([(f"MMSI:{h.mmsi}", k) for k, h in newest.items() if h.imo and f"MMSI:{h.mmsi}" in filed])
        writes = []
        if heard:
            writes.append(("INSERT INTO ship_presence (area, day, ship_key, hours) VALUES ($1, $2, $3, $4) "
                           "ON CONFLICT (area, day, ship_key) DO UPDATE SET hours = EXCLUDED.hours", [(area.key, h.day, h.ship_key, h.hours) for h in heard]))
        if days:
            writes.append(("INSERT INTO ship_presence_days (area, day, ships) VALUES ($1, $2, $3) ON CONFLICT (area, day) DO UPDATE SET "
                           "ships = EXCLUDED.ships, read_at = NOW()", [(area.key, d, n) for d, n in days.items()]))
        if writes:
            await self.db.execute_together(writes)


def _blank(have: Dict[str, Any], key: str, column: str, value: Any) -> Any:
    return None if have.get(key, {}).get(column) else value


__all__ = ["PresenceReader", "TOKEN", "token"]
