"""
services/collector-ships/ship_sources.py

Where ship names come from, and what puts a mark on one.

  Our own AIS   vessel:info and vessel:last_seen in Redis, and vessel_registry. Nothing in Hormuz since November 2026, but 20,000 ships.
  Tracker       hormuz.data-tracking.net, a public tracker of the Gulf and Red Sea (CC BY 4.0, credit it wherever it is shown). Off until
                SHIP_TRACKER_ENABLED=1.
  US list       the Treasury list enrichment already keeps in Redis.
  Other lists   OpenSanctions' maritime file (CC BY-NC: personal use only). Off until SHIP_OPENSANCTIONS_ENABLED=1.
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from ship_store import REGULAR_AREAS, Ship, ShipStore, as_time, unreadable
from shared.utils import ship_identity as si, tracker_watch
from shared.utils.http_client import guarded_get
from shared.utils.quiet_failures import swallowed
from shared.utils.sanctions import SANCTIONS_KEY
from shared.utils.ship_incidents import SWITCH, TRACKER_CREDIT, Notice

logger = logging.getLogger("collector.ships.sources")

TRACKER_URL = os.getenv("SHIP_TRACKER_URL", "https://hormuz.data-tracking.net/api").rstrip("/")
TRACKER_ROWS = 5000
OPENSANCTIONS_URL = "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv"
SERVICE = "collector-ships"


def switched_on(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() in {"1", "true", "yes", "on"}


class TrackerShip(BaseModel):
    """One ship as the public tracker lists it. `mmsi` there is the site's own number; the radio number is `ais_mmsi`."""
    model_config = ConfigDict(extra="ignore", coerce_numbers_to_str=True)

    mmsi: str = Field(min_length=1, max_length=20)
    ais_mmsi: Optional[str] = None
    name: Optional[str] = None
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    timestamp: datetime
    speed: Optional[float] = None
    course: Optional[float] = None
    length: Optional[float] = None
    width: Optional[float] = None
    dwt: Optional[float] = None
    flag: Optional[str] = None
    ship_category: Optional[str] = None
    destination: Optional[str] = None


def _positive(value: Optional[float]) -> Optional[float]:
    return value if value and value > 0 else None


def read_tracker(rows: Any, now: datetime) -> List[TrackerShip]:
    """The tracker's list, without entries that cannot be read or that are dated ahead of now."""
    out = []
    for row in rows if isinstance(rows, list) else []:
        try:
            ship = TrackerShip.model_validate(row)
        except ValidationError as exc:
            unreadable("tracker", str(exc.errors()[0].get("loc")))
            continue
        at = ship.timestamp if ship.timestamp.tzinfo else ship.timestamp.replace(tzinfo=timezone.utc)
        if at > now + timedelta(minutes=10):
            unreadable("tracker", "a time in the future")
            continue
        out.append(ship.model_copy(update={"timestamp": at}))
    return out


def tracker_ships(listed: Sequence[TrackerShip], imos: Dict[str, str]) -> Tuple[List[Ship], Dict[str, List[TrackerShip]]]:
    """(ships ready to store, radio numbers two different ships are using at once)."""
    users: Dict[str, List[TrackerShip]] = {}
    for t in listed:
        number = si.clean_mmsi(t.ais_mmsi)
        if number:
            users.setdefault(number, []).append(t)
    doubled = {m: ts for m, ts in users.items() if len({t.mmsi for t in ts}) > 1}
    ships: Dict[str, Ship] = {}
    for t in listed:
        number = si.clean_mmsi(t.ais_mmsi)
        imo = imos.get(number or "")
        key = si.ship_key(None, None, t.mmsi) if number in doubled else si.ship_key(imo, number, t.mmsi)
        if key is None:
            continue
        speed = t.speed if t.speed is not None and 0 <= t.speed < 60 else None
        ship = Ship(key, None if number in doubled else imo, number, t.mmsi, (t.name or "").strip() or None, t.ship_category, t.flag, _positive(t.length),
                    _positive(t.width), _positive(t.dwt), (t.destination or "").strip() or None, t.timestamp, t.latitude, t.longitude, speed,
                    t.course if t.course is not None and 0 <= t.course <= 360 else None, "tracker")
        old = ships.get(key)
        if old is None or (old.at or t.timestamp) <= t.timestamp:
            ships[key] = ship
    return list(ships.values()), doubled


class ShipSources:
    def __init__(self, db: Any, redis: Any, store: ShipStore):
        self.db, self.raw, self.store = db, getattr(redis, "raw", redis), store

    # -- Names and positions ----------------------------------------------------

    async def imo_by_mmsi(self) -> Dict[str, str]:
        """Radio number to hull number, leaving out hull numbers so many ships send that they are a factory default."""
        rows = await self.db.query("SELECT mmsi, imo FROM vessel_registry WHERE imo IS NOT NULL")
        pairs = [(si.clean_imo(r["imo"]), si.clean_mmsi(r["mmsi"])) for r in rows]
        fake = {imo for imo, numbers in si.shared_imos(pairs).items() if len(numbers) > si.MAX_MMSI_PER_IMO}
        return {m: i for i, m in pairs if i and m and i not in fake}

    async def copy_registry(self) -> int:
        """Every ship our own AIS has named, into the register. Only rows that changed since the last copy are written."""
        imos = await self.imo_by_mmsi()
        rows = await self.db.query("SELECT mmsi, name, vessel_type FROM vessel_registry")
        have = {r["ship_key"]: r for r in await self.db.query("SELECT ship_key, name, vessel_type, mmsi FROM ship_register")}
        ships: Dict[str, Ship] = {}
        moves = []
        for r in rows:
            mmsi = si.clean_mmsi(r["mmsi"])
            if not mmsi:
                continue
            key = si.ship_key(imos.get(mmsi), mmsi) or ""
            old = have.get(key)
            if key.startswith("IMO:") and f"MMSI:{mmsi}" in have:
                moves.append((f"MMSI:{mmsi}", key))
            if old and (old["name"] or None) == (r["name"] or old["name"]) and (r["vessel_type"] or old["vessel_type"]) == old["vessel_type"]:
                continue
            ships[key] = Ship(key, imos.get(mmsi), mmsi, None, r["name"], r["vessel_type"])
        batch = list(ships.values())
        for i in range(0, len(batch), 2000):
            await self.store.save_ships(batch[i:i + 2000])
        await self.store.rename(moves)
        return len(batch)

    async def read_own_ais(self) -> int:
        """The latest position of every ship our own feeds hold, so that any new ship source reaches the register by itself."""
        keys = [k if isinstance(k, str) else k.decode() async for k in self.raw.scan_iter(match="vessel:last_seen:*", count=1000)]
        imos = await self.imo_by_mmsi() if keys else {}
        ships = []
        for i in range(0, len(keys), 1000):
            part = keys[i:i + 1000]
            for key, blob in zip(part, await self.raw.mget(part)):
                mmsi = si.clean_mmsi(key.rsplit(":", 1)[1])
                if not blob or not mmsi:
                    continue
                try:
                    p = json.loads(blob)
                    at = datetime.fromtimestamp(float(p["epoch"]), timezone.utc)
                    lat, lon = float(p["lat"]), float(p["lon"])
                except (ValueError, KeyError, TypeError):
                    unreadable("own_ais", key)
                    continue
                name = si.ship_key(imos.get(mmsi), mmsi) or ""
                ships.append(Ship(name, imos.get(mmsi), mmsi, at=at, lat=lat, lon=lon, speed_kn=p.get("speed"), course_deg=p.get("heading"), source="ais"))
        for i in range(0, len(ships), 2000):
            await self.store.save_ships(ships[i:i + 2000])
        return len(ships)

    async def read_tracker(self) -> Dict[str, int]:
        """One look at the public tracker: the Gulf and the Red Sea, one request each."""
        now = datetime.now(timezone.utc)
        listed: List[TrackerShip] = []
        fresh: Dict[str, int] = {}
        for name, path in ((tracker_watch.GULF, f"/ships?limit={TRACKER_ROWS}"), (tracker_watch.RED_SEA, f"/bab/ships?limit={TRACKER_ROWS}")):
            body = await guarded_get(TRACKER_URL + path, source="hormuz_tracker", service=SERVICE, timeout=60)
            ships_here = read_tracker(body, now) if body is not None else []
            fresh[name] = sum(1 for s in ships_here if (now - s.timestamp).total_seconds() <= tracker_watch.FRESH_SEC)
            listed += ships_here
        await tracker_watch.watch(self.raw, fresh, now.timestamp())
        if not listed:
            return {"listed": 0, "kept": 0}
        ships, doubled = tracker_ships(listed, await self.imo_by_mmsi())
        filed = {r["tracker_id"]: r["ship_key"] for r in await self.db.query(
            "SELECT tracker_id, ship_key FROM ship_register WHERE tracker_id = ANY($1)", [s.tracker_id for s in ships])}
        # The site leaves the radio number out of some answers: a ship already filed under a better number keeps it.
        rank = {"TRK": 0, "MMSI": 1, "IMO": 2}
        moves, final = [], []
        for s in ships:
            old = filed.get(s.tracker_id or "")
            if old and old != s.key and s.mmsi not in doubled:
                if rank[old.split(":")[0]] > rank[s.key.split(":")[0]]:
                    s = Ship(**{**s.__dict__, "key": old})
                elif rank[old.split(":")[0]] < rank[s.key.split(":")[0]]:
                    moves.append((old, s.key))
            final.append(s)
        await self.store.rename(moves)
        final, repeated = await self._without_repeats(final)
        kept = await self.store.save_ships(final)
        reasons = {}
        for number, users in doubled.items():
            names = ", ".join(sorted({(u.name or "unnamed") for u in users}))
            for u in users:
                reasons[f"TRK:{u.mmsi}"] = (f"Two ships are using radio number {number} at once: {names}.", None)
        await self.store.set_marks(si.IDENTITY_CONFLICT, "tracker", reasons)
        await self._mark_quiet(now, {key for key, listed_at in repeated.items() if now - listed_at < si.QUIET_AFTER})
        return {"listed": len(listed), "kept": kept, "repeated": len(repeated)}

    async def _without_repeats(self, ships: Sequence[Ship]) -> Tuple[List[Ship], Dict[str, datetime]]:
        """(the ships, those repeating an old report without time and position, so that the register keeps when it was first given; the time the
        tracker gave each repeat)."""
        last = {r["ship_key"]: si.Report(r["ship_key"], as_time(r["last_seen"]) or datetime.now(timezone.utc), r["last_lat"], r["last_lon"], float(r["last_speed"] or 0),
                                         r["last_course"])
                for r in await self.db.query(
                    "SELECT ship_key, last_seen, last_lat, last_lon, last_speed, last_course FROM ship_register "
                    "WHERE ship_key = ANY($1) AND last_source = 'tracker' AND last_lat IS NOT NULL", [s.key for s in ships])}
        repeated = {s.key: s.at for s in ships if s.key in last and s.at is not None and s.lat is not None and s.lon is not None
                    and si.repeats(si.Report(s.key, s.at, s.lat, s.lon, s.speed_kn or 0.0, s.course_deg), last[s.key])}
        return [replace(s, at=None, lat=None, lon=None, speed_kn=None, course_deg=None) if s.key in repeated else s for s in ships], repeated

    async def _mark_quiet(self, now: datetime, repeated: Set[str]) -> None:
        """`repeated`: ships the tracker still lists with an old report and a new time. They are not marked, as before, until that time is old too."""
        rows = await self.db.query(
            "SELECT ship_key, name, last_seen, last_lat, last_lon, last_speed FROM ship_register "
            "WHERE last_source = 'tracker' AND last_seen > NOW() - INTERVAL '5 days' AND last_lat IS NOT NULL")
        reports = [si.Report(r["ship_key"], as_time(r["last_seen"]) or now, r["last_lat"], r["last_lon"], float(r["last_speed"] or 0)) for r in rows]
        when = {r.ship_key: r.at for r in reports}
        quiet = await asyncio.to_thread(si.went_quiet, reports, now)
        await self.store.set_marks(si.WENT_QUIET, "tracker", {
            key: (f"Under way when it last reported at {when[key]:%d %b %H:%M} UTC; {n} ships within 40 km have reported since. "
                  "Patchy reception can also cause this.", None) for key, n in quiet.items() if key not in repeated})

    # -- Marks ------------------------------------------------------------------

    async def mark_sanctioned(self) -> int:
        blob = await self.raw.get(SANCTIONS_KEY)
        index = (json.loads(blob) if blob else {}).get("vessels") or {}
        if not index.get("imo"):
            # No list is not an empty list: leave the marks as they are.
            unreadable("us_list", "no ship list in Redis")
            return 0
        rows = await self.db.query("SELECT ship_key, imo, mmsi FROM ship_register")
        reasons = {}
        for r in rows:
            why = si.sanction_reason(r["imo"], r["mmsi"], index)
            if why:
                reasons[r["ship_key"]] = (why, "https://sanctionssearch.ofac.treas.gov/")
        await self.store.set_marks(si.SANCTIONED, "us_treasury", reasons)
        return len(reasons)

    async def mark_listed_elsewhere(self) -> int:
        text = await guarded_get(OPENSANCTIONS_URL, source="opensanctions", service=SERVICE, timeout=120, expect_json=False)
        listings = [x for x in (si.listing(row) for row in csv.DictReader(io.StringIO(text or ""))) if x]
        if len(listings) < 1000:
            unreadable("other_lists", f"{len(listings)} ships in the file")
            return 0
        by_imo = {imo: (why, url) for imo, _numbers, why, url in listings if imo}
        by_mmsi = {m: (why, url) for imo, numbers, why, url in listings if not imo for m in numbers}
        reasons = {}
        for r in await self.db.query("SELECT ship_key, imo, mmsi FROM ship_register"):
            hit = by_imo.get(r["imo"] or "") or (None if r["imo"] else by_mmsi.get(r["mmsi"] or ""))
            if hit:
                reasons[r["ship_key"]] = hit
        await self.store.set_marks(si.LISTED_ELSEWHERE, "opensanctions", reasons)
        return len(reasons)

    async def mark_attacked(self) -> int:
        """Ships named in attack and seizure notices, which collector-macro reads (strait_reports.py). A notice gives a name, so it must be the
        only ship in the register with it."""
        # Only what the newest reading still lists: a notice the site has withdrawn stops marking a ship.
        listed = await self.db.query("""SELECT name, said_on AS date, what, mmsi, area, source FROM ship_notices
                                        WHERE updated_at > (SELECT MAX(updated_at) FROM ship_notices) - INTERVAL '10 minutes'""")
        if not listed:
            return 0
        incidents = [Notice.model_validate(row) for row in listed]
        rows = await self.db.query("SELECT ship_key, mmsi, UPPER(name) AS name FROM ship_register WHERE UPPER(name) = ANY($1) OR mmsi = ANY($2)",
                                   [i.name.strip().upper() for i in incidents], [m for m in (si.clean_mmsi(i.mmsi) for i in incidents) if m])
        names = Counter(r["name"] for r in rows)
        reasons: Dict[str, Tuple[str, Optional[str]]] = {}
        for i in sorted(incidents, key=lambda x: x.date):
            for r in rows:
                exact = si.clean_mmsi(i.mmsi) is not None and r["mmsi"] == si.clean_mmsi(i.mmsi)
                if exact or (r["name"] == i.name.strip().upper() and names[r["name"]] == 1):
                    reasons[r["ship_key"]] = (f"{i.what}, {i.date}{', ' + i.area if i.area else ''}." + ("" if exact else " Matched by name."), i.source)
        await self.store.set_marks(si.ATTACKED, "notices", reasons)
        return len(reasons)

    async def mark_regulars(self) -> int:
        rows = await self.db.query(
            """SELECT ship_key, COUNT(DISTINCT (seen_at AT TIME ZONE 'UTC')::date) AS days, STRING_AGG(DISTINCT area, ',') AS areas
               FROM ship_sightings WHERE ship_key IS NOT NULL AND area = ANY($1) AND seen_at > NOW() - INTERVAL '90 days'
               GROUP BY ship_key HAVING COUNT(DISTINCT (seen_at AT TIME ZONE 'UTC')::date) >= $2""", REGULAR_AREAS, si.REGULAR_DAYS)
        await self.store.set_marks(si.GULF_REGULAR, "sightings", {
            r["ship_key"]: (f"Seen on {r['days']} days in the last 90 at {str(r['areas']).replace(',', ', ')}.", None) for r in rows})
        return len(rows)

    async def mark_shared_hulls(self) -> int:
        """One hull number sent by two radio numbers over the same days. A change of flag gives a ship a new number once; both at once do not fit."""
        rows = await self.db.query("SELECT mmsi, imo, name FROM vessel_registry WHERE imo IS NOT NULL")
        shared = si.shared_imos((si.clean_imo(r["imo"]), si.clean_mmsi(r["mmsi"])) for r in rows)
        shared = {i: m for i, m in shared.items() if len(m) <= si.MAX_MMSI_PER_IMO}
        names = {str(r["mmsi"]): r["name"] for r in rows}
        numbers = sorted({m for ms in shared.values() for m in ms})
        spans = {str(r["mmsi"]): (as_time(r["first"]), as_time(r["last"])) for r in await self.db.query(
            "SELECT mmsi, MIN(occurred_at) AS first, MAX(occurred_at) AS last FROM vessel_positions "
            "WHERE mmsi = ANY($1) AND occurred_at > NOW() - INTERVAL '90 days' GROUP BY mmsi", numbers)} if numbers else {}
        reasons = {}
        for imo, ms in shared.items():
            seen = sorted((spans[m] for m in ms if m in spans), key=lambda s: s[0])
            if any(a[1] and b[0] and a[1] - b[0] > timedelta(days=1) for a, b in zip(seen, seen[1:])):
                who = "; ".join(f"{m} ({names.get(m) or 'unnamed'})" for m in sorted(ms))
                reasons[f"IMO:{imo}"] = (f"Hull number IMO {imo} is being sent by {len(ms)} radio numbers over the same days: {who}.", None)
        await self.store.set_marks(si.IDENTITY_CONFLICT, "own_ais", reasons)
        return len(reasons)

    async def refresh_marks(self) -> Dict[str, int]:
        """Every mark. One source failing leaves its marks as they were and does not stop the others."""
        jobs = [("sanctioned", self.mark_sanctioned), ("regulars", self.mark_regulars), ("shared_hulls", self.mark_shared_hulls)]
        if switched_on(SWITCH):
            jobs.append(("attacked", self.mark_attacked))
        if switched_on("SHIP_OPENSANCTIONS_ENABLED"):
            jobs.append(("listed_elsewhere", self.mark_listed_elsewhere))
        out = {}
        for name, job in jobs:
            try:
                out[name] = await job()
            except Exception as exc:
                swallowed("collector.ships.marks", exc, logger, detail=name, variant=name)
        return out


__all__ = ["ShipSources", "TRACKER_CREDIT", "TrackerShip", "read_tracker", "switched_on", "tracker_ships"]
