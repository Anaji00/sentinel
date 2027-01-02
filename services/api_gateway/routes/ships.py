"""
services/api_gateway/routes/ships.py

Ships seen by satellite, ships that reported a name, and what marks them (written by services/collector-ships).

A contact is a hull in a picture. Its verdict says how well a name fits: "one" ship could be it, a "shortlist" could, or it is "unknown".
Unknown is not dark: it means none of the sources read here placed a ship there. `gap` on a pass is large hulls minus ships reporting a
position in the area. It is a record that nobody has graded, and no alert reads it.
"""

import time
from datetime import date, datetime
from typing import Any, Dict, List, Literal, Optional, Tuple

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import BaseModel

from services.api_gateway.dependencies import get_db, get_redis_optional
from shared.utils.rbac import Role, require_role
from shared.utils.ship_areas import AREAS, BY_KEY
from shared.utils.ship_detect import COUNTED_LENGTH_M
from shared.utils.ship_presence import CREDIT as PRESENCE_CREDIT
from shared.utils.tracker_watch import INSIDE_DAYS, LIST_OF_AREA, DayInside, InsideLow, LowList, inside_low, low_lists, read_record

router = APIRouter(prefix="/api/v1/ships", tags=["Ships"])

CREDIT = ("Photos: Copernicus Sentinel-2. Radar: Copernicus Sentinel-1. Ship names in the Gulf and Red Sea: hormuz.data-tracking.net "
          "(CC BY 4.0). Lists: US Treasury; OpenSanctions (CC BY-NC). " + PRESENCE_CREDIT)
CONTACT_DAYS = 10
SHIP_DAYS = 3
HEARD_SHOWN = 60


class Mark(BaseModel):
    mark: str
    why: str
    source: str
    url: Optional[str] = None
    since: datetime


class Ship(BaseModel):
    ship_key: str
    name: Optional[str] = None
    imo: Optional[str] = None
    mmsi: Optional[str] = None
    vessel_type: Optional[str] = None
    flag: Optional[str] = None
    length_m: Optional[float] = None
    destination: Optional[str] = None
    lat: Optional[float] = None
    lon: Optional[float] = None
    speed_kn: Optional[float] = None
    course_deg: Optional[float] = None
    first_seen: Optional[datetime] = None
    last_seen: Optional[datetime] = None
    source: Optional[str] = None
    marks: List[Mark] = []


class Candidate(BaseModel):
    ship_key: str
    name: Optional[str] = None
    distance_m: float
    score: float


class Contact(BaseModel):
    label: str
    area: str
    source: Literal["photo", "radar"]
    seen_at: datetime
    lat: float
    lon: float
    length_m: float
    width_m: float
    axis_deg: Optional[float] = None
    heading_deg: Optional[float] = None
    fast_craft: bool
    fixed: bool
    sightings: int
    verdict: Literal["one", "shortlist", "unknown"]
    ship: Optional[Ship] = None
    candidates: List[Candidate] = []


class SatellitePass(BaseModel):
    scene: str
    area: str
    source: Literal["photo", "radar"]
    status: str
    seen_at: Optional[datetime] = None
    searched: Optional[float] = None
    hulls: Optional[int] = None
    large_hulls: Optional[int] = None
    fixed_hulls: Optional[int] = None
    named: Optional[int] = None
    reporting: Optional[int] = None
    gap: Optional[int] = None
    note: Optional[str] = None


class Area(BaseModel):
    key: str
    name: str
    box: List[float]
    clear: str
    latest: Optional[SatellitePass] = None


class DayHeard(BaseModel):
    """How many ships were heard in an area on one day. A day that has not been read is not in the list."""
    day: date
    ships: int


class HeardAt(BaseModel):
    area: str
    day: date
    hours: float


class HeardShip(Ship):
    hours: float


class HeardDay(BaseModel):
    """Who was heard in an area on the newest day that is read, about four days ago. It says nothing about where in the area a ship was."""
    day: date
    total: int
    fishing: int
    marked: int
    ships: List[HeardShip]


class AreaDetail(Area):
    passes: List[SatellitePass]
    contacts: List[Contact]
    ships: List[Ship]
    heard: List[DayHeard] = []
    heard_last: Optional[HeardDay] = None                # None: no day is read yet, which is not "nobody was heard"
    tracker_low: Optional[LowList] = None                # the tracker behind this area's names sends far fewer ships than usual
    inside_low: Optional[InsideLow] = None               # the list is as usual, but few or none of its ships are inside this water
    credit: str = CREDIT


class ShipMap(BaseModel):
    areas: List[Area]
    contacts: List[Contact]
    ships: List[Ship]
    credit: str = CREDIT


class Register(BaseModel):
    total: int
    marked: Dict[str, int]
    ships: List[Ship]
    credit: str = CREDIT


class Sighting(BaseModel):
    id: Optional[int] = None
    source: str
    area: str
    seen_at: datetime
    lat: float
    lon: float
    length_m: Optional[float] = None
    width_m: Optional[float] = None
    axis_deg: Optional[float] = None
    heading_deg: Optional[float] = None
    speed_kn: Optional[float] = None
    strength: Optional[float] = None
    fast_craft: Optional[bool] = None
    ship_key: Optional[str] = None
    label: Optional[str] = None
    has_picture: bool = False


class FilmstripFrame(BaseModel):
    id: int
    source: str
    seen_at: datetime
    length_m: Optional[float] = None
    width_m: Optional[float] = None
    axis_deg: Optional[float] = None
    heading_deg: Optional[float] = None
    speed_kn: Optional[float] = None
    strength: Optional[float] = None
    fast_craft: bool = False
    picture: str


class ContactDetail(Contact):
    picture: Optional[str] = None
    picture_taken: Optional[datetime] = None
    history: List[Sighting]
    filmstrip: List[FilmstripFrame] = []
    credit: str = CREDIT


class ShipDetail(Ship):
    history: List[Sighting]
    heard: List[HeardAt] = []
    credit: str = CREDIT


_NEWEST_PASS = """SELECT DISTINCT ON (area) * FROM ship_passes WHERE area = ANY($1) AND status <> 'failed' AND seen_at IS NOT NULL
                  ORDER BY area, seen_at DESC"""
_LAST_PASSES = """SELECT * FROM ship_passes WHERE area = ANY($1) AND status <> 'failed' AND seen_at IS NOT NULL ORDER BY seen_at DESC LIMIT 40"""
# Ships are counted from the stored sightings, without anything known by now to be fixed: a jetty or an islet is often only recognised after
# several passes, and the counts written with the earlier ones still hold it. A pass whose sightings are gone keeps its written counts.
_COUNTED = """
    SELECT p.scene, p.area, p.source, p.status, p.seen_at, p.searched, p.fixed_hulls, p.named, p.reporting, p.gap, p.note,
           CASE WHEN n.stored > 0 THEN n.ships ELSE p.hulls END AS hulls, CASE WHEN n.stored > 0 THEN n.large ELSE p.large_hulls END AS large_hulls
    FROM ({passes}) p CROSS JOIN LATERAL (
        SELECT COUNT(*) AS stored, COUNT(*) FILTER (WHERE c.fixed IS NOT TRUE) AS ships,
               COUNT(*) FILTER (WHERE c.fixed IS NOT TRUE AND NOT s.fast_craft AND s.length_m >= {large}) AS large
        FROM ship_sightings s LEFT JOIN ship_contacts c ON c.label = s.label
        WHERE s.scene = p.scene AND s.area = p.area AND s.source = p.source) n
    ORDER BY p.seen_at DESC"""


def _passes_sql(passes: str) -> str:
    return _COUNTED.format(passes=passes, large=COUNTED_LENGTH_M)


# The newest pass that could see the water, per area: a clouded pass does not wipe the ships of the one before it.
_CONTACTS = """
    WITH newest AS (
        SELECT DISTINCT ON (area) area, scene FROM ship_passes
        WHERE area = ANY($1) AND status = 'done' AND searched >= 0.3 AND seen_at > NOW() - make_interval(days => $2)
        ORDER BY area, seen_at DESC)
    SELECT c.label, c.area, s.source, s.seen_at, s.lat, s.lon, s.length_m, s.width_m, s.axis_deg, s.heading_deg, s.fast_craft, c.fixed,
           c.sightings, c.verdict, c.ship_key, c.candidates
    FROM newest n JOIN ship_sightings s ON s.scene = n.scene AND s.area = n.area JOIN ship_contacts c ON c.label = s.label
    ORDER BY s.length_m DESC"""
_SHIP = """SELECT ship_key, name, imo, mmsi, vessel_type, flag, length_m, destination, last_lat AS lat, last_lon AS lon, last_speed AS speed_kn,
                  last_course AS course_deg, first_seen, last_seen, last_source AS source FROM ship_register"""


async def _ships(db, rows: List[Dict[str, Any]]) -> List[Ship]:
    """Register rows with their marks."""
    marks: Dict[str, List[Mark]] = {}
    for m in await db.query("SELECT ship_key, mark, why, source, url, first_marked AS since FROM ship_marks "
                            "WHERE ended_at IS NULL AND ship_key = ANY($1) ORDER BY mark", [r["ship_key"] for r in rows]):
        marks.setdefault(m["ship_key"], []).append(Mark.model_validate({k: v for k, v in m.items() if k != "ship_key"}))
    return [Ship.model_validate({**r, "marks": marks.get(r["ship_key"], [])}) for r in rows]


async def _contacts(db, rows: List[Dict[str, Any]]) -> List[Contact]:
    keys = {r["ship_key"] for r in rows if r["ship_key"]} | {c["ship_key"] for r in rows for c in r["candidates"] or []}
    named = {s.ship_key: s for s in await _ships(db, await db.query(_SHIP + " WHERE ship_key = ANY($1)", list(keys)))} if keys else {}
    out = []
    for r in rows:
        shortlist = [{**c, "name": named[c["ship_key"]].name if c["ship_key"] in named else None} for c in r["candidates"] or []]
        out.append(Contact.model_validate({**r, "ship": named.get(r["ship_key"]), "candidates": shortlist}))
    return out


# Ships with a mark that is a warning first, then those that are not fishing boats, then those with a name.
_HEARD = """
    SELECT p.hours, EXISTS (SELECT 1 FROM ship_marks m WHERE m.ship_key = p.ship_key AND m.ended_at IS NULL AND m.mark <> 'gulf_regular') AS warned,
           r.vessel_type ILIKE 'fishing%' AS fishing, r.*
    FROM ship_presence p JOIN ({ships}) r ON r.ship_key = p.ship_key WHERE p.area = $1 AND p.day = $2
    ORDER BY warned DESC, (r.vessel_type ILIKE 'fishing%') IS TRUE, (r.name IS NULL), p.hours DESC, p.ship_key"""


async def _heard_last(db, area: str, days: List[DayHeard]) -> Optional[HeardDay]:
    if not days:
        return None
    rows = await db.query(_HEARD.format(ships=_SHIP), area, days[0].day)
    shown = rows[:HEARD_SHOWN]
    hours = {r["ship_key"]: r["hours"] for r in shown}
    return HeardDay(day=days[0].day, total=len(rows) or days[0].ships, fishing=sum(1 for r in rows if r["fishing"]), marked=sum(1 for r in rows if r["warned"]),
                    ships=[HeardShip(**s.model_dump(), hours=hours[s.ship_key]) for s in await _ships(db, shown)])


_INSIDE = """SELECT FLOOR(EXTRACT(EPOCH FROM NOW() - seen_at) / 86400)::int AS ago, COUNT(DISTINCT ship_key)::int AS ships, MAX(seen_at) AS last
             FROM ship_sightings WHERE area = $1 AND source = 'tracker' AND seen_at > NOW() - make_interval(days => $2) AND seen_at <= NOW()
             GROUP BY 1"""


async def _tracker(db, redis, area: str) -> Tuple[Optional[LowList], Optional[InsideLow]]:
    """(a warning about the whole list behind this area, a warning about this area alone). Never both: the first explains the second."""
    name = LIST_OF_AREA.get(area)
    record = await read_record(redis) if name else None
    if name is None or record is None:
        return None, None
    now = time.time()
    low = next((x for x in low_lists(record, now) if x.area == name), None)
    if low:
        return low, None
    return None, inside_low([DayInside.model_validate(r) for r in await db.query(_INSIDE, area, INSIDE_DAYS)], record, name, now)


async def _latest(db, keys: List[str]) -> Dict[str, SatellitePass]:
    rows = await db.query(_passes_sql(_NEWEST_PASS), keys)
    return {r["area"]: SatellitePass.model_validate(r) for r in rows}


@router.get("/map", response_model=ShipMap)
async def ship_map(db=Depends(get_db), _user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> ShipMap:
    """What to draw: the hulls of each area's newest usable pass, and ships that reported a position there in the last three days."""
    keys = [a.key for a in AREAS]
    latest = await _latest(db, keys)
    ships = await db.query(
        _SHIP + """ WHERE last_seen > NOW() - make_interval(days => $1) AND last_lat IS NOT NULL
                    AND (last_source = 'tracker' OR ship_key IN (SELECT ship_key FROM ship_marks WHERE ended_at IS NULL))
                    ORDER BY last_seen DESC LIMIT 3000""", SHIP_DAYS)
    return ShipMap(areas=[Area(key=a.key, name=a.name, box=list(a.box), clear=a.clear, latest=latest.get(a.key)) for a in AREAS],
                   contacts=await _contacts(db, await db.query(_CONTACTS, keys, CONTACT_DAYS)), ships=await _ships(db, ships))


@router.get("/areas/{area}", response_model=AreaDetail)
async def ship_area(area: str = Path(max_length=40), db=Depends(get_db), redis=Depends(get_redis_optional),
                    _user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> AreaDetail:
    """One place: its last passes, the hulls in the newest one, and the ships reporting there in the last three days."""
    a = BY_KEY.get(area)
    if a is None:
        raise HTTPException(status_code=404, detail="No such area")
    passes = [SatellitePass.model_validate(r) for r in await db.query(_passes_sql(_LAST_PASSES), [area])]
    ships = await db.query(_SHIP + """ WHERE last_seen > NOW() - make_interval(days => $1) AND last_lat BETWEEN $2 AND $3
                                       AND last_lon BETWEEN $4 AND $5 ORDER BY last_seen DESC LIMIT 1000""",
                           SHIP_DAYS, a.box[0], a.box[2], a.box[1], a.box[3])
    tracker_low, few_inside = await _tracker(db, redis, area)
    heard = [DayHeard.model_validate(r) for r in await db.query(
        "SELECT day::text AS day, ships FROM ship_presence_days WHERE area = $1 ORDER BY day DESC LIMIT 60", area)]
    return AreaDetail(key=a.key, name=a.name, box=list(a.box), clear=a.clear, latest=passes[0] if passes else None, passes=passes,
                      contacts=await _contacts(db, await db.query(_CONTACTS, [area], CONTACT_DAYS)), ships=await _ships(db, ships),
                      tracker_low=tracker_low, inside_low=few_inside,
                      heard=heard, heard_last=await _heard_last(db, area, heard))


def _encode_png(raw_b64: str) -> str:
    return f"data:image/png;base64,{''.join(raw_b64.split())}"


@router.get("/contacts/{label}", response_model=ContactDetail)
async def ship_contact(label: str = Path(pattern=r"^[A-Z]{2}-\d{4,7}$"), db=Depends(get_db),
                       _user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> ContactDetail:
    """One hull: its newest picture, multi-pass satellite filmstrip, and every pass that saw it."""
    row = await db.query_one(
        """SELECT c.label, c.area, s.source, s.seen_at, s.lat, s.lon, s.length_m, s.width_m, s.axis_deg, s.heading_deg, s.fast_craft, c.fixed,
                  c.sightings, c.verdict, c.ship_key, c.candidates
           FROM ship_contacts c JOIN ship_sightings s ON s.label = c.label WHERE c.label = $1 ORDER BY s.seen_at DESC LIMIT 1""", label)
    if not row:
        raise HTTPException(status_code=404, detail="No such contact")
    # Read as text: the database helper is not asked to carry raw bytes.
    shots = await db.query(
        """SELECT id, source, seen_at, length_m, width_m, axis_deg, heading_deg, speed_kn, strength, fast_craft,
                  encode(picture, 'base64') AS png
           FROM ship_sightings WHERE label = $1 AND picture IS NOT NULL
           ORDER BY seen_at DESC LIMIT 12""",
        label,
    ) or []
    history = await db.query(
        """SELECT id, source, area, seen_at, lat, lon, length_m, width_m, axis_deg, heading_deg, speed_kn, strength,
                  fast_craft, ship_key, label, picture IS NOT NULL AS has_picture
           FROM ship_sightings WHERE label = $1 ORDER BY seen_at DESC LIMIT 100""",
        label,
    ) or []
    contact = (await _contacts(db, [row]))[0]
    filmstrip = [
        FilmstripFrame(
            id=int(s["id"]),
            source=s["source"],
            seen_at=s["seen_at"],
            length_m=s.get("length_m"),
            width_m=s.get("width_m"),
            axis_deg=s.get("axis_deg"),
            heading_deg=s.get("heading_deg"),
            speed_kn=s.get("speed_kn"),
            strength=s.get("strength"),
            fast_craft=bool(s.get("fast_craft", False)),
            picture=_encode_png(s["png"]),
        )
        for s in shots
        if s.get("png")
    ]
    newest = filmstrip[0] if filmstrip else None
    return ContactDetail(
        **contact.model_dump(),
        picture=newest.picture if newest else None,
        picture_taken=newest.seen_at if newest else None,
        history=[Sighting.model_validate(h) for h in history],
        filmstrip=filmstrip,
    )


@router.get("/register", response_model=Register)
async def ship_register(mark: Optional[str] = Query(None, max_length=40), q: Optional[str] = Query(None, min_length=2, max_length=60),
                        limit: int = Query(100, ge=1, le=500), db=Depends(get_db),
                        _user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Register:
    """Every ship with a name or number: marked ships first, or a search by name, IMO or MMSI."""
    rows = await db.query(
        _SHIP + """ r WHERE ($1::text IS NULL OR EXISTS (SELECT 1 FROM ship_marks m WHERE m.ship_key = r.ship_key AND m.ended_at IS NULL AND m.mark = $1))
                    AND ($2::text IS NULL OR r.imo = $2 OR r.mmsi = $2 OR POSITION(UPPER($2) IN UPPER(r.name)) > 0)
                    ORDER BY EXISTS (SELECT 1 FROM ship_marks m WHERE m.ship_key = r.ship_key AND m.ended_at IS NULL) DESC,
                             r.last_seen DESC NULLS LAST LIMIT $3""", mark, q.strip() if q else None, limit)
    total = await db.query_one("SELECT COUNT(*) AS n FROM ship_register")
    marked = await db.query("SELECT mark, COUNT(DISTINCT ship_key) AS n FROM ship_marks WHERE ended_at IS NULL GROUP BY mark")
    return Register(total=int((total or {}).get("n") or 0), marked={m["mark"]: int(m["n"]) for m in marked}, ships=await _ships(db, rows))


@router.get("/register/{ship_key}", response_model=ShipDetail)
async def one_ship(ship_key: str = Path(pattern=r"^(IMO|MMSI|TRK):\w{1,20}$"), db=Depends(get_db),
                   _user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> ShipDetail:
    """One ship: its marks, and where it reported or was seen in the watched areas."""
    row = await db.query_one(_SHIP + " WHERE ship_key = $1", ship_key)
    if not row:
        raise HTTPException(status_code=404, detail="No such ship")
    history = await db.query("SELECT source, area, seen_at, lat, lon, length_m, ship_key, label FROM ship_sightings WHERE ship_key = $1 "
                             "ORDER BY seen_at DESC LIMIT 200", ship_key)
    ship = (await _ships(db, [row]))[0]
    heard = await db.query("SELECT area, day::text AS day, hours FROM ship_presence WHERE ship_key = $1 ORDER BY day DESC LIMIT 120", ship_key)
    return ShipDetail(**ship.model_dump(), history=[Sighting.model_validate(h) for h in history], heard=[HeardAt.model_validate(h) for h in heard])
