"""
services/collector-ships/ship_store.py

What collector-ships knows, in Postgres: ships, marks, contacts, sightings and passes (migration 0163).
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from shared.utils import ship_identity as si
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped
from shared.utils.ship_areas import AREAS, BY_KEY, area_of
from shared.utils.ship_detect import COUNTED_LENGTH_M, Hull

logger = logging.getLogger("collector.ships.store")

MAX_ATTEMPTS = 3
PICTURE_DAYS = 60
SIGHTING_DAYS = 180
# The same patch in the same radar pass is found at the same place to within a metre or so.
SAME_HULL_DEG = 0.0001
# A ship's report is kept when it has moved this far or this long after the last one kept: 48 polls a day would be a million rows a month.
KEEP_MOVED_M = 1500.0
KEEP_EVERY = timedelta(hours=3)

_SHIP_SQL = """
    INSERT INTO ship_register AS r (ship_key, imo, mmsi, tracker_id, name, vessel_type, flag, length_m, width_m, dwt, destination,
                                    first_seen, last_seen, last_lat, last_lon, last_speed, last_course, last_source, updated_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $12, $13, $14, $15, $16, $17, NOW())
    ON CONFLICT (ship_key) DO UPDATE SET
        imo = COALESCE(EXCLUDED.imo, r.imo), mmsi = COALESCE(EXCLUDED.mmsi, r.mmsi), tracker_id = COALESCE(EXCLUDED.tracker_id, r.tracker_id),
        name = COALESCE(EXCLUDED.name, r.name), vessel_type = COALESCE(EXCLUDED.vessel_type, r.vessel_type),
        flag = COALESCE(EXCLUDED.flag, r.flag), length_m = COALESCE(EXCLUDED.length_m, r.length_m),
        width_m = COALESCE(EXCLUDED.width_m, r.width_m), dwt = COALESCE(EXCLUDED.dwt, r.dwt),
        destination = COALESCE(EXCLUDED.destination, r.destination), first_seen = LEAST(r.first_seen, EXCLUDED.first_seen),
        last_lat = CASE WHEN EXCLUDED.last_seen >= COALESCE(r.last_seen, '-infinity') THEN EXCLUDED.last_lat ELSE r.last_lat END,
        last_lon = CASE WHEN EXCLUDED.last_seen >= COALESCE(r.last_seen, '-infinity') THEN EXCLUDED.last_lon ELSE r.last_lon END,
        last_speed = CASE WHEN EXCLUDED.last_seen >= COALESCE(r.last_seen, '-infinity') THEN EXCLUDED.last_speed ELSE r.last_speed END,
        last_course = CASE WHEN EXCLUDED.last_seen >= COALESCE(r.last_seen, '-infinity') THEN EXCLUDED.last_course ELSE r.last_course END,
        last_source = CASE WHEN EXCLUDED.last_seen >= COALESCE(r.last_seen, '-infinity') THEN EXCLUDED.last_source ELSE r.last_source END,
        last_seen = GREATEST(r.last_seen, EXCLUDED.last_seen), updated_at = NOW()
"""
_REPORT_SQL = """
    INSERT INTO ship_sightings (source, area, seen_at, lat, lon, length_m, heading_deg, speed_kn, ship_key)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (ship_key, source, seen_at) WHERE source IN ('tracker', 'ais') DO NOTHING
"""
_MARK_SQL = """
    INSERT INTO ship_marks AS m (ship_key, mark, why, source, url) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ship_key, mark, source) DO UPDATE SET why = EXCLUDED.why, url = EXCLUDED.url, last_confirmed = NOW(), ended_at = NULL,
        first_marked = CASE WHEN m.ended_at IS NULL THEN m.first_marked ELSE NOW() END
"""
_CONTACT_SQL = """
    INSERT INTO ship_contacts AS c (label, area, number, first_seen, last_seen, lat, lon, length_m, width_m, sightings, fixed, ship_key, verdict, candidates)
    VALUES ($1, $2, $3, $4, $4, $5, $6, $7, $8, 1, $9, $10, $11, $12)
    ON CONFLICT (label) DO UPDATE SET
        first_seen = LEAST(c.first_seen, EXCLUDED.first_seen), sightings = c.sightings + 1, fixed = EXCLUDED.fixed,
        lat = CASE WHEN EXCLUDED.last_seen >= c.last_seen THEN EXCLUDED.lat ELSE c.lat END,
        lon = CASE WHEN EXCLUDED.last_seen >= c.last_seen THEN EXCLUDED.lon ELSE c.lon END,
        length_m = CASE WHEN EXCLUDED.last_seen >= c.last_seen THEN EXCLUDED.length_m ELSE c.length_m END,
        width_m = CASE WHEN EXCLUDED.last_seen >= c.last_seen THEN EXCLUDED.width_m ELSE c.width_m END,
        ship_key = CASE WHEN EXCLUDED.verdict = 'unknown' THEN c.ship_key ELSE EXCLUDED.ship_key END,
        verdict = CASE WHEN EXCLUDED.verdict = 'unknown' THEN c.verdict ELSE EXCLUDED.verdict END,
        candidates = CASE WHEN EXCLUDED.verdict = 'unknown' THEN c.candidates ELSE EXCLUDED.candidates END,
        last_seen = GREATEST(c.last_seen, EXCLUDED.last_seen)
"""
_SIGHTING_SQL = """
    INSERT INTO ship_sightings (source, area, scene, seen_at, lat, lon, length_m, width_m, axis_deg, heading_deg, strength, fast_craft,
                                ship_key, label, picture)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
"""
_PASS_SQL = """
    INSERT INTO ship_passes AS p (scene, area, source, status, seen_at, searched, hulls, large_hulls, fixed_hulls, named, reporting, gap, note)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    ON CONFLICT (scene, area) DO UPDATE SET status = EXCLUDED.status, attempts = p.attempts + 1, seen_at = COALESCE(EXCLUDED.seen_at, p.seen_at),
        searched = EXCLUDED.searched, hulls = EXCLUDED.hulls, large_hulls = EXCLUDED.large_hulls, fixed_hulls = EXCLUDED.fixed_hulls,
        named = EXCLUDED.named, reporting = EXCLUDED.reporting, gap = EXCLUDED.gap, note = EXCLUDED.note, processed_at = NOW()
"""
# A pass's counts, worked out from what is stored for it less the sightings that are structures ($4).
_RECOUNT_SQL = """
    UPDATE ship_passes p SET hulls = n.hulls, large_hulls = n.large, fixed_hulls = n.fixed, named = n.named,
        gap = CASE WHEN p.status = 'done' AND COALESCE(p.searched, 0) >= 0.8 THEN n.large - n.large_fixed - p.reporting ELSE NULL END
    FROM (SELECT COUNT(*) AS hulls, COUNT(*) FILTER (WHERE s.length_m >= $3 AND NOT s.fast_craft) AS large, COUNT(*) FILTER (WHERE c.fixed) AS fixed,
                 COUNT(*) FILTER (WHERE c.fixed AND s.length_m >= $3 AND NOT s.fast_craft) AS large_fixed, COUNT(s.ship_key) AS named
          FROM ship_sightings s LEFT JOIN ship_contacts c USING (label) WHERE s.scene = $1 AND s.area = $2 AND s.source = 'radar' AND NOT (s.id = ANY($4::bigint[]))) n
    WHERE p.scene = $1 AND p.area = $2 AND p.source = 'radar'
"""
# What remeasure_radar.py found before it first changed a pass, so that --undo can put it back.
_KEPT = {"sightings": "ship_sightings_before_remeasure", "contacts": "ship_contacts_before_remeasure", "passes": "ship_passes_before_remeasure"}
_KEEP_SQL = (
    f"CREATE TABLE IF NOT EXISTS {_KEPT['sightings']} AS SELECT id, scene, area, label, length_m, width_m FROM ship_sightings WITH NO DATA",
    f"CREATE TABLE IF NOT EXISTS {_KEPT['contacts']} AS SELECT * FROM ship_contacts WITH NO DATA",
    f"CREATE TABLE IF NOT EXISTS {_KEPT['passes']} AS SELECT * FROM ship_passes WITH NO DATA",
)
_KEEP_PASS_SQL = (
    f"""INSERT INTO {_KEPT['sightings']} SELECT id, scene, area, label, length_m, width_m FROM ship_sightings s WHERE scene = $1 AND area = $2
        AND source = 'radar' AND NOT EXISTS (SELECT 1 FROM {_KEPT['passes']} p WHERE p.scene = $1 AND p.area = $2)""",
    f"""INSERT INTO {_KEPT['contacts']} SELECT c.* FROM ship_contacts c WHERE c.area = $2
        AND NOT EXISTS (SELECT 1 FROM {_KEPT['passes']} p WHERE p.area = $2 AND $1::text IS NOT NULL)""",
    f"""INSERT INTO {_KEPT['passes']} SELECT p.* FROM ship_passes p WHERE p.scene = $1 AND p.area = $2
        AND NOT EXISTS (SELECT 1 FROM {_KEPT['passes']} k WHERE k.scene = $1 AND k.area = $2)""",
)
_UNDO_SQL = (
    # Only what the script itself added goes: ships in a kept pass that were not in it before, and contacts left without any sighting.
    f"""DELETE FROM ship_sightings s USING {_KEPT['passes']} p WHERE s.scene = p.scene AND s.area = p.area AND s.source = 'radar'
        AND s.area = $1 AND NOT EXISTS (SELECT 1 FROM {_KEPT['sightings']} k WHERE k.id = s.id)""",
    f"""DELETE FROM ship_contacts c WHERE c.area = $1 AND EXISTS (SELECT 1 FROM {_KEPT['passes']} p WHERE p.area = $1)
        AND NOT EXISTS (SELECT 1 FROM {_KEPT['contacts']} k WHERE k.label = c.label)
        AND NOT EXISTS (SELECT 1 FROM ship_sightings s WHERE s.label = c.label)""",
    f"UPDATE ship_sightings s SET length_m = k.length_m, width_m = k.width_m FROM {_KEPT['sightings']} k WHERE s.id = k.id AND k.area = $1",
    # A contact seen again since keeps what the newer pass said of it.
    f"""UPDATE ship_contacts c SET first_seen = k.first_seen, last_seen = k.last_seen, lat = k.lat, lon = k.lon, length_m = k.length_m,
        width_m = k.width_m, sightings = k.sightings, fixed = k.fixed, ship_key = k.ship_key, verdict = k.verdict, candidates = k.candidates
        FROM {_KEPT['contacts']} k WHERE c.label = k.label AND c.area = $1
        AND NOT EXISTS (SELECT 1 FROM ship_sightings s WHERE s.label = c.label AND s.source IN ('photo', 'radar') AND s.seen_at > k.last_seen)""",
    f"""UPDATE ship_passes p SET seen_at = k.seen_at, searched = k.searched, status = k.status, attempts = k.attempts, hulls = k.hulls, large_hulls = k.large_hulls,
        fixed_hulls = k.fixed_hulls, named = k.named, reporting = k.reporting, gap = k.gap, note = k.note, processed_at = k.processed_at
        FROM {_KEPT['passes']} k WHERE p.scene = k.scene AND p.area = k.area AND p.area = $1""",
    *(f"DELETE FROM {table} WHERE area = $1" for table in _KEPT.values()),
)


def as_time(value: Any) -> Optional[datetime]:
    """The database helper returns timestamps as text."""
    if value is None:
        return None
    t = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class Ship:
    """One ship as a source describes it now."""
    key: str
    imo: Optional[str] = None
    mmsi: Optional[str] = None
    tracker_id: Optional[str] = None
    name: Optional[str] = None
    vessel_type: Optional[str] = None
    flag: Optional[str] = None
    length_m: Optional[float] = None
    width_m: Optional[float] = None
    dwt: Optional[float] = None
    destination: Optional[str] = None
    at: Optional[datetime] = None
    lat: Optional[float] = None
    lon: Optional[float] = None
    speed_kn: Optional[float] = None
    course_deg: Optional[float] = None
    source: Optional[str] = None

    def row(self) -> tuple:
        return (self.key, self.imo, self.mmsi, self.tracker_id, self.name, self.vessel_type, self.flag, self.length_m, self.width_m,
                self.dwt, self.destination, self.at, self.lat, self.lon, self.speed_kn, self.course_deg, self.source)


@dataclass(frozen=True)
class Found:
    """A hull with its place on the ground and its picture."""
    hull: Hull
    lat: float
    lon: float
    picture: bytes


class ShipStore:
    def __init__(self, db: Any):
        self.db = db
        self._saving = asyncio.Lock()          # labels are numbered in turn, and photos and radar run side by side

    # -- Ships and their reports ------------------------------------------------

    async def save_ships(self, ships: Sequence[Ship]) -> int:
        """Store what a source says about ships, and the reports worth keeping. Returns the number of reports kept."""
        if not ships:
            return 0
        latest = {r["ship_key"]: r for r in await self.db.query(
            "SELECT DISTINCT ON (ship_key) ship_key, seen_at, lat, lon FROM ship_sightings "
            "WHERE ship_key = ANY($1) AND source IN ('tracker', 'ais') AND seen_at > NOW() - INTERVAL '2 days' "
            "ORDER BY ship_key, seen_at DESC", [s.key for s in ships])}
        reports = []
        for s in ships:
            where = area_of(s.lat, s.lon)
            if where is None or s.at is None or s.lat is None or s.lon is None:
                continue
            old = latest.get(s.key)
            if old:
                since = s.at - (as_time(old["seen_at"]) or s.at)
                if since <= timedelta(0) or (since < KEEP_EVERY and si.haversine_m(s.lat, s.lon, old["lat"], old["lon"]) < KEEP_MOVED_M):
                    continue
            reports.append((s.source, where, s.at, s.lat, s.lon, s.length_m, s.course_deg, s.speed_kn, s.key))
        writes: List[Tuple[str, List[tuple]]] = [(_SHIP_SQL, [s.row() for s in ships])]
        if reports:
            writes.append((_REPORT_SQL, reports))
        await self.db.execute_together(writes)
        return len(reports)

    async def rename(self, moves: Sequence[Tuple[str, str]]) -> None:
        """A ship filed under a weaker number gets its better one: (old key, new key). Its history moves with it."""
        moves = [(a, b) for a, b in moves if a != b]
        if not moves:
            return
        await self.db.execute_together([
            ("""INSERT INTO ship_register (ship_key, imo, mmsi, tracker_id, name, vessel_type, flag, length_m, width_m, dwt, destination,
                       first_seen, last_seen, last_lat, last_lon, last_speed, last_course, last_source)
                SELECT $2, imo, mmsi, tracker_id, name, vessel_type, flag, length_m, width_m, dwt, destination,
                       first_seen, last_seen, last_lat, last_lon, last_speed, last_course, last_source
                FROM ship_register WHERE ship_key = $1 ON CONFLICT (ship_key) DO NOTHING""", moves),
            ("""UPDATE ship_register n SET first_seen = LEAST(n.first_seen, o.first_seen), tracker_id = COALESCE(n.tracker_id, o.tracker_id),
                       length_m = COALESCE(n.length_m, o.length_m), width_m = COALESCE(n.width_m, o.width_m), dwt = COALESCE(n.dwt, o.dwt),
                       flag = COALESCE(n.flag, o.flag)
                FROM ship_register o WHERE o.ship_key = $1 AND n.ship_key = $2""", moves),
            ("""UPDATE ship_sightings s SET ship_key = $2 WHERE ship_key = $1 AND NOT EXISTS (
                    SELECT 1 FROM ship_sightings d WHERE d.ship_key = $2 AND d.source = s.source AND d.seen_at = s.seen_at)""", moves),
            ("UPDATE ship_contacts SET ship_key = $2 WHERE ship_key = $1", moves),
            ("""INSERT INTO ship_presence SELECT area, day, $2, hours FROM ship_presence WHERE ship_key = $1
                ON CONFLICT (area, day, ship_key) DO UPDATE SET hours = LEAST(24, ship_presence.hours + EXCLUDED.hours)""", moves),
            ("DELETE FROM ship_presence WHERE ship_key = $1", [(a,) for a, _ in moves]),
            ("""INSERT INTO ship_marks SELECT $2, mark, why, source, url, first_marked, last_confirmed, ended_at
                FROM ship_marks WHERE ship_key = $1 ON CONFLICT DO NOTHING""", moves),
            ("DELETE FROM ship_marks WHERE ship_key = $1", [(a,) for a, _ in moves]),
            ("DELETE FROM ship_register WHERE ship_key = $1", [(a,) for a, _ in moves]),
        ])

    async def set_marks(self, mark: str, source: str, reasons: Dict[str, Tuple[str, Optional[str]]]) -> Tuple[int, int]:
        """Put one mark on exactly these ships: {ship: (why, link)}. One that no longer qualifies is ended, not deleted."""
        writes: List[Tuple[str, List[tuple]]] = []
        if reasons:
            writes.append((_MARK_SQL, [(k, mark, why, source, url) for k, (why, url) in reasons.items()]))
        gone = [r["ship_key"] for r in await self.db.query(
            "SELECT ship_key FROM ship_marks WHERE mark = $1 AND source = $2 AND ended_at IS NULL AND NOT (ship_key = ANY($3))",
            mark, source, list(reasons))]
        if gone:
            writes.append(("UPDATE ship_marks SET ended_at = NOW() WHERE ship_key = $1 AND mark = $2 AND source = $3",
                           [(k, mark, source) for k in gone]))
        if writes:
            await self.db.execute_together(writes)
        return len(reasons), len(gone)

    async def reports_near(self, area: str, when: datetime) -> List[si.Report]:
        """For each ship, the report closest in time to a satellite pass, from the area and 25 km around it."""
        south, west, north, east = BY_KEY[area].box
        rows = await self.db.query(
            """SELECT DISTINCT ON (s.ship_key) s.ship_key, s.seen_at, s.lat, s.lon, s.speed_kn, s.heading_deg,
                      COALESCE(r.length_m, s.length_m) AS length_m
               FROM (SELECT ship_key, seen_at, lat, lon, speed_kn, heading_deg, length_m FROM ship_sightings
                     WHERE source IN ('tracker', 'ais') AND seen_at BETWEEN $1 AND $2
                       AND lat BETWEEN $3 AND $4 AND lon BETWEEN $5 AND $6
                     UNION ALL
                     SELECT ship_key, last_seen, last_lat, last_lon, last_speed, last_course, length_m FROM ship_register
                     WHERE last_seen BETWEEN $1 AND $2 AND last_lat BETWEEN $3 AND $4 AND last_lon BETWEEN $5 AND $6) s
               LEFT JOIN ship_register r USING (ship_key)
               ORDER BY s.ship_key, ABS(EXTRACT(EPOCH FROM s.seen_at - $7::timestamptz))""",
            when - si.MAX_AGE_STILL, when + si.MAX_AGE_STILL, south - 0.25, north + 0.25, west - 0.25, east + 0.25, when)
        reports = [si.Report(r["ship_key"], as_time(r["seen_at"]) or when, r["lat"], r["lon"], float(r["speed_kn"] or 0), r["heading_deg"],
                             r["length_m"]) for r in rows]
        return [r for r in reports if si.usable(r, when)]

    # -- Satellite passes -------------------------------------------------------

    async def finished(self, scenes: Sequence[str], area: str) -> Dict[str, bool]:
        """Which passes need no more work: read, or tried as often as allowed."""
        rows = await self.db.query("SELECT scene, status, attempts FROM ship_passes WHERE area = $1 AND scene = ANY($2)", area, list(scenes))
        return {r["scene"]: r["status"] != "failed" or r["attempts"] >= MAX_ATTEMPTS for r in rows}

    async def fail_pass(self, scene: str, area: str, source: str, note: str) -> None:
        await self.db.execute(_PASS_SQL, scene, area, source, "failed", None, None, None, None, None, None, None, None, note[:300])

    async def save_pass(self, scene: str, area: str, source: str, seen_at: datetime, searched: float, found: Sequence[Found],
                        tracker_live: bool, adding_to: Optional[Sequence[int]] = None) -> Dict[str, Any]:
        """Label, name and store everything one pass saw, with the hidden-ship count. All of it or none of it.
        With `adding_to`, more ships go into a radar pass already stored: their labels are never those of its other ships, and its counts cover
        both, less the stored sightings named in `adding_to`, which are structures."""
        async with self._saving:
            hulls = [si.Seen(f.lat, f.lon, f.hull.length_m, f.hull.width_m, f.hull.axis_deg, f.hull.heading_deg) for f in found]
            known = [si.Known(r["label"], as_time(r["last_seen"]) or seen_at, r["lat"], r["lon"], r["length_m"], bool(r["fixed"]))
                     for r in await self.db.query(
                "SELECT label, last_seen, lat, lon, length_m, fixed FROM ship_contacts WHERE area = $1 AND last_seen BETWEEN $2 AND $3 "
                "AND NOT ($4 AND label IN (SELECT label FROM ship_sightings WHERE scene = $5 AND area = $1 AND label IS NOT NULL))",
                area, seen_at - si.LABEL_MEMORY, seen_at + si.LABEL_MEMORY, adding_to is not None, scene)]
            top = await self.db.query_one("SELECT COALESCE(MAX(number), 0) AS n FROM ship_contacts WHERE area = $1", area)
            number = int((top or {}).get("n") or 0)
            labels = await asyncio.to_thread(si.give_labels, hulls, known, seen_at)
            history: Dict[str, List[Tuple[datetime, float, float, float, float]]] = {}
            for r in await self.db.query(
                    "SELECT label, seen_at, lat, lon, length_m, axis_deg FROM ship_sightings WHERE label = ANY($1) AND source = $2",
                    [x for x in labels if x], source):
                history.setdefault(r["label"], []).append((as_time(r["seen_at"]) or seen_at, r["lat"], r["lon"], r["length_m"], r["axis_deg"]))
            old_fixed = {r["label"] for r in await self.db.query("SELECT label FROM ship_contacts WHERE label = ANY($1) AND fixed",
                                                                 [x for x in labels if x])}
            reports = await self.reports_near(area, seen_at) if tracker_live else []
            named = await asyncio.to_thread(si.name_hulls, hulls, reports, seen_at, source)
            contacts, sightings = [], []
            fixed_count = large = large_fixed = named_count = 0
            for f, hull, label, (verdict, candidates) in zip(found, hulls, labels, named):
                if label is None:
                    number += 1
                    label = f"{BY_KEY[area].prefix}-{number:04d}"
                past = history.get(label, []) + [(seen_at, hull.lat, hull.lon, hull.length_m, hull.axis_deg)]
                fixed = label in old_fixed or si.looks_fixed(past)
                if fixed:
                    verdict, candidates = "unknown", []
                    fixed_count += 1
                if f.hull.counted:
                    large += 1
                    large_fixed += fixed
                key = candidates[0].ship_key if verdict == "one" else None
                named_count += key is not None
                contacts.append((label, area, int(label.rsplit("-", 1)[1]), seen_at, hull.lat, hull.lon, hull.length_m, hull.width_m, fixed, key,
                                 verdict, [{"ship_key": c.ship_key, "score": c.score, "distance_m": c.distance_m} for c in candidates]))
                sightings.append((source, area, scene, seen_at, hull.lat, hull.lon, hull.length_m, hull.width_m, hull.axis_deg, hull.heading_deg,
                                  f.hull.strength, f.hull.fast_craft, key, label, f.picture))
            reporting = gap = None
            box = BY_KEY[area].box
            if tracker_live:
                there = [si.at_time(r, seen_at) for r in reports if r.length_m is None or r.length_m >= 100]
                reporting = sum(1 for lat, lon in there if box[0] <= lat <= box[2] and box[1] <= lon <= box[3])
                if searched >= 0.8:
                    gap = large - large_fixed - reporting
            status = "done" if searched >= 0.05 else "cloudy"
            writes: List[Tuple[str, List[tuple]]] = []
            if contacts:
                writes += [(_CONTACT_SQL, contacts), (_SIGHTING_SQL, sightings)]
            writes.append((_PASS_SQL, [(scene, area, source, status, seen_at, searched, len(found), large, fixed_count, named_count, reporting,
                                        gap, None if tracker_live else "no ship reports for this moment")]))
            if adding_to is not None:
                writes.append((_RECOUNT_SQL, [(scene, area, COUNTED_LENGTH_M, list(adding_to))]))
            await self.db.execute_together(writes)
            return {"hulls": len(found), "large": large, "fixed": fixed_count, "named": named_count, "reporting": reporting, "gap": gap}

    async def remeasure_pass(self, scene: str, area: str, found: Sequence[Found], structures: Sequence[Tuple[float, float]], apply: bool
                             ) -> Tuple[Dict[str, Any], List[Found], List[int]]:
        """Put new lengths and widths on the ships a radar pass already holds, and mark what turned out to be a structure as fixed.
        (what changed, the ships it does not hold yet, the stored sightings that are structures)"""
        old = await self.db.query("""SELECT id, lat, lon, length_m, label FROM ship_sightings WHERE scene = $1 AND area = $2 AND source = 'radar'""",
                                  scene, area)
        sizes: List[Tuple[int, float, float]] = []
        now: List[float] = []
        held, built, built_labels = set(), [], []

        def here(r: Dict[str, Any], lat: float, lon: float) -> bool:
            return abs(lat - r["lat"]) < SAME_HULL_DEG and abs(lon - r["lon"]) < SAME_HULL_DEG

        for r in old:
            same = [i for i, f in enumerate(found) if here(r, f.lat, f.lon)]
            if same:
                held.add(same[0])
                sizes.append((r["id"], found[same[0]].hull.length_m, found[same[0]].hull.width_m))
            elif any(here(r, lat, lon) for lat, lon in structures):
                built.append(r["id"])
                built_labels.append(r["label"])
                continue
            now.append(found[same[0]].hull.length_m if same else r["length_m"])
        missing = [f for i, f in enumerate(found) if i not in held]
        if apply and (sizes or built):
            await self.db.execute_together([
                ("UPDATE ship_sightings SET length_m = $2, width_m = $3 WHERE id = $1", sizes),
                ("UPDATE ship_contacts SET fixed = TRUE, ship_key = NULL, verdict = 'unknown', candidates = '[]' WHERE label = $1 AND area = $2",
                 [(label, area) for label in built_labels if label]),
                ("""UPDATE ship_contacts c SET length_m = s.length_m, width_m = s.width_m
                    FROM (SELECT DISTINCT ON (label) label, length_m, width_m FROM ship_sightings
                          WHERE area = $1 AND source IN ('photo', 'radar') AND label IS NOT NULL ORDER BY label, seen_at DESC) s
                    WHERE c.label = s.label AND c.area = $1""", [(area,)]),
                (_RECOUNT_SQL, [(scene, area, COUNTED_LENGTH_M, built)])])
        now += [f.hull.length_m for f in missing]
        return {"ships_before": len(old), "structures": len(built), "measured": len(sizes), "added": len(missing), "ships": len(now),
                "large_before": sum(1 for r in old if r["length_m"] >= COUNTED_LENGTH_M), "large": sum(1 for n in now if n >= COUNTED_LENGTH_M),
                "longest_before": max((r["length_m"] for r in old), default=0), "longest": max(now, default=0)}, missing, built

    async def keep_pass(self, scene: str, area: str) -> None:
        """Put a copy of a radar pass, its ships and its area's contacts aside before the first change to them."""
        for sql in _KEEP_SQL:
            await self.db.execute(sql)
        await self.db.execute_together([(sql, [(scene, area)]) for sql in _KEEP_PASS_SQL])

    async def undo_remeasure(self, area: str) -> None:
        for sql in _KEEP_SQL:
            await self.db.execute(sql)
        await self.db.execute_together([(sql, [(area,)]) for sql in _UNDO_SQL])

    async def tracker_live(self, when: datetime) -> bool:
        """Whether ship reports were arriving around a pass. Without them a gap would count our own silence."""
        row = await self.db.query_one("SELECT COUNT(*) AS n FROM ship_sightings WHERE source IN ('tracker', 'ais') AND seen_at BETWEEN $1 AND $2",
                                      when - timedelta(hours=2), when + timedelta(hours=2))
        return int((row or {}).get("n") or 0) >= 5

    # -- Upkeep -----------------------------------------------------------------

    async def tidy(self) -> None:
        """Pictures are kept two months and sightings six; the register, marks and passes stay."""
        await self.db.execute("UPDATE ship_sightings SET picture = NULL WHERE picture IS NOT NULL AND seen_at < NOW() - make_interval(days => $1)",
                              PICTURE_DAYS)
        await self.db.execute("DELETE FROM ship_sightings WHERE seen_at < NOW() - make_interval(days => $1)", SIGHTING_DAYS)


REGULAR_AREAS = [a.key for a in AREAS if a.regular]


def unreadable(where: str, detail: str) -> None:
    dropped(f"collector.ships.{where}", "a record that does not identify a ship", logger, detail=detail[:120])
    _collector_metrics("collector-ships").rejected(where)


__all__ = ["Found", "REGULAR_AREAS", "Ship", "ShipStore", "as_time", "unreadable"]
