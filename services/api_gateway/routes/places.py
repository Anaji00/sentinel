"""
services/api_gateway/routes/places.py

The pages about sensitive places, and the map layers they share with the world map.

  GET /api/v1/places                each place with its one-word verdict
  GET /api/v1/places/map            military aircraft, GPS jamming, airspace warnings, attacks on ships and blackouts, worldwide
  GET /api/v1/places/{key}          one place in full
  GET /api/v1/places/plants/{plant}/picture   the newest clear satellite pass over a gas plant, as a PNG
  GET /api/v1/places/{key}/replay   where ships were, a few hours at a time, from the stored positions

The rules are in shared/utils/sensitive_places.py. A source that failed is returned as not read (shared/utils/place_layers.py), never as empty.
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Dict, List, Mapping, Optional, Tuple, Type, TypeVar

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, ValidationError

from services.api_gateway.dependencies import get_db, get_redis_client
from shared.utils import place_layers as layers
from shared.utils import plant_heat as heat
from shared.utils import sensitive_places as sp
from shared.utils import ship_incidents as si
from shared.utils.conflict_zones import NAV_WARNINGS_KEY
from shared.utils.maritime_behaviour import is_tanker
from shared.utils.military_aircraft import SNAPSHOT_KEY, MilitaryAircraft, MilitarySnapshot
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
from shared.utils.place_layers import Reading
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json

logger = logging.getLogger("api.places")

T = TypeVar("T", bound=BaseModel)

router = APIRouter(prefix="/api/v1/places", tags=["Places"])

ATTACK_DAYS, REPORT_MAX_AGE = 30, timedelta(hours=6)
REPLAY_DAYS_MAX, REPLAY_STEP_HOURS, REPLAY_POINTS_MAX = 14, 6, 60_000
OIL_SYMBOL = "BZ=F"
PLANT_MAX_AGE = timedelta(days=3)                         # the collector looks for a new pass every six hours
AIRSPACE_CREDIT = "EASA Conflict Zone Information Bulletins"
AIRSPACE_MAX_AGE = timedelta(days=2)

_PORTWATCH_SQL = """
    SELECT DISTINCT ON (entity_id, obs_date) obs_date, n_total FROM portwatch_daily
    WHERE kind = 'chokepoint' AND strpos(lower(name), $1) > 0 AND obs_date >= $2 ORDER BY entity_id, obs_date, first_seen_at DESC
"""
_PORTWATCH_MIX_SQL = """
    SELECT entity_id, obs_date, n_total, n_tanker, n_container, n_dry_bulk, n_general_cargo, n_roro,
           import_tons, export_tons, first_seen_at
    FROM portwatch_daily
    WHERE kind = 'chokepoint' AND strpos(lower(name), $1) > 0 AND obs_date >= $2
    ORDER BY entity_id, obs_date DESC, first_seen_at DESC
"""
_TRACKER_SQL = """
    SELECT DISTINCT ON (series, obs_date) series, obs_date, value FROM alt_series
    WHERE feed = $1 AND series = ANY($2::text[]) ORDER BY series, obs_date, first_seen_at DESC
"""
_LAST_READ_SQL = "SELECT max(attempted_at) AS at FROM altdata_fetch_log WHERE feed = $1 AND ok"
_INCIDENTS_SQL = """
    SELECT incident_id, kind, lat, lon, occurred_at, vessel_type, place, fire, sunk, abandoned, casualty, report FROM ship_incidents
    WHERE occurred_at > $1 ORDER BY occurred_at DESC
"""
_AIRSPACE_SQL = """
    SELECT czib_id, title, link, country, valid_until, zone_ids FROM easa_czibs
    WHERE status = 'Active' AND (valid_until IS NULL OR valid_until >= CURRENT_DATE) ORDER BY country
"""
_AIRSPACE_READ_SQL = "SELECT max(updated_at) AS at FROM easa_czibs"
_FUEL_SQL = "SELECT week_ending, value FROM eia_weekly WHERE series = 'retail_gasoline' AND week_ending >= $1 ORDER BY week_ending"
_OIL_SQL = "SELECT day, close FROM macro_daily_bars WHERE symbol = $1 AND day >= $2 ORDER BY day"
_PLANT_SQL = "SELECT plant, day, lit, steady, scene, seen_at, picture IS NOT NULL AS pictured FROM plant_heat WHERE plant = ANY($1::text[]) ORDER BY day"
_PLANT_PICTURE_SQL = "SELECT day, picture FROM plant_heat WHERE plant = $1 AND picture IS NOT NULL ORDER BY day DESC LIMIT 1"
_REPLAY_NEWEST_SQL = "SELECT max(occurred_at) AS at FROM vessel_positions WHERE occurred_at > $1"
_REPLAY_SQL = """
    SELECT DISTINCT ON (bucket, p.mmsi) time_bucket($1::interval, p.occurred_at) AS bucket, p.mmsi, p.lat, p.lon, r.vessel_type
    FROM vessel_positions p LEFT JOIN vessel_registry r ON r.mmsi = p.mmsi
    WHERE p.occurred_at >= $2 AND p.occurred_at < $3 AND p.lat BETWEEN $4 AND $6 AND p.lon BETWEEN $5 AND $7
    ORDER BY bucket, p.mmsi, p.occurred_at DESC LIMIT $8
"""


class Airspace(BaseModel):
    title: str
    country: Optional[str]
    link: Optional[str]
    valid_until: Optional[date]
    zone_ids: List[str]


class Attack(BaseModel):
    incident_id: str
    kind: str
    attack: bool
    lat: float
    lon: float
    occurred_at: datetime
    vessel_type: str
    place: str
    fire: bool
    sunk: bool
    abandoned: bool
    casualty: bool
    report: str


class Week(BaseModel):
    week_ending: date
    per_day: float


class Prices(BaseModel):
    gasoline: List[Dict[str, Any]]                       # {day, value} in dollars a gallon, weekly
    oil: List[Dict[str, Any]]                            # {day, value} in dollars a barrel, daily


class CargoRevision(BaseModel):
    obs_date: date
    initial_total: int
    latest_total: int
    delta: int


class CargoMix(BaseModel):
    """Latest 7-day average vessel-class breakdown and bitemporal IMF PortWatch revision diffs."""
    days_averaged: int
    latest_date: Optional[date] = None
    tanker_per_day: float = 0.0
    container_per_day: float = 0.0
    dry_bulk_per_day: float = 0.0
    general_cargo_per_day: float = 0.0
    roro_per_day: float = 0.0
    import_tons_per_day: Optional[float] = None
    export_tons_per_day: Optional[float] = None
    revisions: List[CargoRevision] = []


class PlantDay(BaseModel):
    day: date
    lit: int


class PlantHeat(BaseModel):
    """Flares and furnaces burning at a gas plant on each clear satellite pass."""
    key: str
    name: str
    what: str
    steady: int
    before: float                                        # burning on an average pass before the war
    days: List[PlantDay]
    reference_pictures: List[PlantDay]                   # files in frontend/public/places/plants
    picture_day: Optional[date]
    latest_scene: Optional[str] = None
    latest_seen_at: Optional[datetime] = None


class PlaceCard(BaseModel):
    key: str
    name: str
    why: str
    verdict: sp.Verdict
    headline: str
    reasons: List[str]
    counts: List[sp.Count]
    attacks_7d: Optional[int]


class PlacePage(PlaceCard):
    box: sp.Box
    labels: List[sp.Label]
    ship_areas: List[str]                                # read from /api/v1/ships/areas/{area}
    normal_label: str
    recent_label: Optional[str]
    history: Dict[str, List[Week]]
    attacks: Optional[Reading[Attack]]                   # None where nobody collects reports for this water
    aircraft: Reading[MilitaryAircraft]
    jamming: Reading[layers.JammedCell]
    airspace: Reading[Airspace]
    sea_warnings: Reading[layers.SeaWarning]
    blackouts: Reading[layers.Blackout]
    countries: Dict[str, str]
    prices: Optional[Prices]
    plants: Optional[Reading[PlantHeat]]                 # None where no plant is watched
    cargo_mix: Optional[CargoMix] = None


class MapLayers(BaseModel):
    attacks: Reading[Attack]
    aircraft: Reading[MilitaryAircraft]
    jamming: Reading[layers.JammedCell]
    airspace: Reading[Airspace]
    blackouts: Reading[layers.Blackout]


class ReplayFrame(BaseModel):
    at: datetime
    ships: List[List[float]]                             # [lon, lat, 1 for a tanker else 0]


class Replay(BaseModel):
    read: bool
    start: Optional[datetime] = None
    end: Optional[datetime] = None
    step_hours: int = REPLAY_STEP_HOURS
    ships: int = 0
    cut: bool = False
    note: str
    frames: List[ReplayFrame] = []


def _when(value: Any) -> Optional[datetime]:
    """The database client returns timestamps as text."""
    if value is None:
        return None
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


async def _snapshot(redis: Any, key: str, model: Any = None) -> Any:
    """A stored snapshot, checked against `model` when given. None when missing or unreadable."""
    try:
        blob = await getattr(redis, "raw", redis).get(key)
        if not blob:
            return None
        if model is not None:
            return model.model_validate_json(blob)
        value = json.loads(blob)
        return value if isinstance(value, dict) else None
    except (ValidationError, ValueError) as e:
        swallowed("api.places.snapshot_decode", e, logger, detail=key)
    except Exception as e:
        swallowed("api.places.snapshot_read", e, logger, detail=key)
    return None


async def read_counts(db: Any, place: sp.Place, today: date) -> Tuple[List[sp.Count], Dict[str, List[Dict[str, Any]]]]:
    """Every source's count for a place against its fixed normal, and each source's weekly history."""
    rows = await db.query(_PORTWATCH_SQL, place.portwatch_name, place.normal.start) or []
    ports = {r["obs_date"]: float(r["n_total"]) for r in rows if r["n_total"] is not None}
    normal = sp.normal_per_day(ports, place.normal)
    recent = sp.normal_per_day(ports, place.recent) if place.recent else None
    counts = [sp.count_traffic(sp.PORTWATCH, ports, today, normal, recent)]
    history = {sp.PORTWATCH: layers.weekly(ports)}
    if place.tracker_series:
        by_day: Dict[date, Dict[str, float]] = {}
        for r in await db.query(_TRACKER_SQL, si.FEED, list(place.tracker_series)) or []:
            by_day.setdefault(r["obs_date"], {})[r["series"]] = float(r["value"])
        # The tracker holds no days from before the crisis, so PortWatch's normal stands for both.
        daily = {d: sum(v.values()) for d, v in by_day.items() if len(v) == len(place.tracker_series)}
        counts.append(sp.count_traffic(sp.TRACKER, daily, today, normal, recent))
        history[sp.TRACKER] = layers.weekly(daily)
    return counts, history


async def _attacks(db: Any, now: datetime) -> Reading[Attack]:
    at = _when((await db.query(_LAST_READ_SQL, si.INCIDENTS_FEED))[0]["at"])
    if at is None or now - at > REPORT_MAX_AGE:
        return Reading[Attack](read=False, as_of=at, credit=si.INCIDENT_CREDIT)
    rows = await db.query(_INCIDENTS_SQL, now - timedelta(days=ATTACK_DAYS)) or []
    return Reading[Attack](read=True, as_of=at, credit=si.INCIDENT_CREDIT, items=[Attack(attack=r["kind"] in sp.ATTACK_KINDS, **r) for r in rows])


async def _airspace(db: Any, now: datetime) -> Reading[Airspace]:
    at = _when((await db.query(_AIRSPACE_READ_SQL))[0]["at"])
    if at is None or now - at > AIRSPACE_MAX_AGE:
        return Reading[Airspace](read=False, as_of=at, credit=AIRSPACE_CREDIT)
    rows = await db.query(_AIRSPACE_SQL) or []
    return Reading[Airspace](read=True, as_of=at, credit=AIRSPACE_CREDIT, items=[Airspace.model_validate(dict(r)) for r in rows])


async def _plants(db: Any, keys: Tuple[str, ...], now: datetime) -> Reading[PlantHeat]:
    """The passes stored with the code, then the ones read since. Not read when the collector has not looked lately, however full the chart is."""
    at = _when((await db.query(_LAST_READ_SQL, heat.FEED))[0]["at"])
    stored: Dict[str, Dict[date, Dict[str, Any]]] = {}
    pictured: Dict[str, date] = {}
    for r in await db.query(_PLANT_SQL, list(keys)) or []:
        stored.setdefault(r["plant"], {})[r["day"]] = {
            "lit": r["lit"],
            "steady": r.get("steady"),
            "scene": r.get("scene"),
            "seen_at": _when(r.get("seen_at")),
        }
        if r["pictured"]:
            pictured[r["plant"]] = r["day"]
    items = []
    for key in keys:
        plant = heat.plants()[key]
        merged: Dict[date, Dict[str, Any]] = {
            d: {"lit": n, "steady": len(plant.spots), "scene": None, "seen_at": None}
            for d, n in plant.history.items()
        }
        for d, rec in stored.get(key, {}).items():
            merged[d] = rec
        sorted_days = sorted(merged.items())
        latest_rec = sorted_days[-1][1] if sorted_days else {}
        items.append(
            PlantHeat(
                key=key,
                name=plant.name,
                what=plant.what,
                steady=int(latest_rec["steady"]) if latest_rec.get("steady") is not None else len(plant.spots),
                before=round(plant.before, 1),
                days=[PlantDay(day=d, lit=int(rec["lit"])) for d, rec in sorted_days],
                picture_day=pictured.get(key),
                reference_pictures=[PlantDay(day=d, lit=plant.history[d]) for d in plant.pictures],
                latest_scene=latest_rec.get("scene"),
                latest_seen_at=latest_rec.get("seen_at"),
            )
        )
    return Reading[PlantHeat](read=at is not None and now - at <= PLANT_MAX_AGE, as_of=at, credit=heat.CREDIT, items=items)


def _compute_cargo_mix(rows: List[Mapping[str, Any]]) -> Optional[CargoMix]:
    """Summarize the latest 7 days of vessel-class counts and any bitemporal IMF revisions in the last 30 days."""
    if not rows:
        return None
    by_entity_day: Dict[Tuple[str, date], List[Mapping[str, Any]]] = {}
    for r in rows:
        d = r.get("obs_date")
        if d is None:
            continue
        eid = str(r.get("entity_id") or "")
        by_entity_day.setdefault((eid, d), []).append(r)
    if not by_entity_day:
        return None
    latest_by_day: Dict[date, Dict[str, Optional[float]]] = {}
    revisions: List[CargoRevision] = []
    cols = ("n_tanker", "n_container", "n_dry_bulk", "n_general_cargo", "n_roro", "import_tons", "export_tons")
    for (_eid, d), snaps in sorted(by_entity_day.items(), key=lambda kv: (kv[0][1], kv[0][0]), reverse=True):
        # Rows arrive ordered by first_seen_at DESC: index 0 is newest, -1 is initial read.
        newest = snaps[0]
        oldest = snaps[-1]
        agg = latest_by_day.setdefault(d, {c: None for c in cols})
        for c in cols:
            val = newest.get(c)
            if val is not None:
                agg[c] = (agg[c] or 0.0) + float(val)
        if len(snaps) > 1 and newest.get("n_total") is not None and oldest.get("n_total") is not None:
            delta = int(newest["n_total"]) - int(oldest["n_total"])
            if delta != 0:
                revisions.append(
                    CargoRevision(
                        obs_date=d,
                        initial_total=int(oldest["n_total"]),
                        latest_total=int(newest["n_total"]),
                        delta=delta,
                    )
                )
    recent_days = sorted(latest_by_day.keys(), reverse=True)[:7]
    if not recent_days:
        return None
    n = len(recent_days)

    def _avg(col: str) -> float:
        vals = [float(latest_by_day[d][col]) for d in recent_days if latest_by_day[d].get(col) is not None]
        return round(sum(vals) / len(vals), 1) if vals else 0.0

    def _avg_opt(col: str) -> Optional[float]:
        vals = [float(latest_by_day[d][col]) for d in recent_days if latest_by_day[d].get(col) is not None]
        return round(sum(vals) / len(vals), 1) if vals else None

    return CargoMix(
        days_averaged=n,
        latest_date=recent_days[0],
        tanker_per_day=_avg("n_tanker"),
        container_per_day=_avg("n_container"),
        dry_bulk_per_day=_avg("n_dry_bulk"),
        general_cargo_per_day=_avg("n_general_cargo"),
        roro_per_day=_avg("n_roro"),
        import_tons_per_day=_avg_opt("import_tons"),
        export_tons_per_day=_avg_opt("export_tons"),
        revisions=revisions[:6],
    )


async def _cargo_mix(db: Any, place: sp.Place, today: date) -> Optional[CargoMix]:
    rows = await db.query(_PORTWATCH_MIX_SQL, place.portwatch_name, today - timedelta(days=30)) or []
    return _compute_cargo_mix(rows)


async def _tried(name: str, read: Awaitable[Reading[T]], item: Type[T], credit: str) -> Reading[T]:
    """A table that can't be read leaves its own panel "not read" and the rest of the page standing."""
    try:
        return await read
    except Exception as e:
        swallowed(f"api.places.{name}", e, logger)
        return Reading[item](read=False, credit=credit)


def _here(attacks: Reading[Attack], box: sp.Box) -> Reading[Attack]:
    return attacks.model_copy(update={"items": [a for a in attacks.items if sp.inside(box, a.lat, a.lon)]})


def _this_week(place: sp.Place, here: Reading[Attack], now: datetime) -> Optional[int]:
    if not place.attack_reports or not here.read:
        return None
    return sum(1 for a in here.items if a.attack and now - a.occurred_at <= timedelta(days=7))


async def _card(db: Any, place: sp.Place, attacks: Reading[Attack], now: datetime) -> Tuple[Dict[str, Any], Dict[str, List[Dict[str, Any]]]]:
    counts, history = await read_counts(db, place, now.date())
    week = _this_week(place, _here(attacks, place.box), now)
    judged = sp.judge(place, counts, week)
    return dict(key=place.key, name=place.name, why=place.why, counts=counts, attacks_7d=week, **judged.model_dump()), history


async def _prices(db: Any, since: date) -> Prices:
    fuel = await db.query(_FUEL_SQL, since) or []
    oil = await db.query(_OIL_SQL, OIL_SYMBOL, since) or []
    return Prices(gasoline=[{"day": r["week_ending"].isoformat(), "value": float(r["value"])} for r in fuel],
                  oil=[{"day": r["day"].isoformat(), "value": float(r["close"])} for r in oil])


async def _list(db: Any) -> List[Dict[str, Any]]:
    now = datetime.now(timezone.utc)
    attacks = await _tried("attacks", _attacks(db, now), Attack, si.INCIDENT_CREDIT)
    return [PlaceCard(**(await _card(db, p, attacks, now))[0]).model_dump(mode="json") for p in sp.PLACES.values()]


async def place_cards(db: Any, redis: Any) -> List[PlaceCard]:
    """The verdicts as the place pages show them, from the same stored answer, for any other page that speaks about these waters."""
    held = await cached_json(getattr(redis, "raw", redis), cache_key("places"), lambda: _list(db), ttl=600, max_stale=3600)
    return [PlaceCard.model_validate(card) for card in held]


async def _page(db: Any, redis: Any, place: sp.Place) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    attacks = await _tried("attacks", _attacks(db, now), Attack, si.INCIDENT_CREDIT)
    airspace = await _tried("airspace", _airspace(db, now), Airspace, AIRSPACE_CREDIT)
    card, history = await _card(db, place, attacks, now)
    feeds: Optional[Mapping[str, Any]] = await _snapshot(redis, OSINT_FEEDS_REDIS_KEY)
    planes = await _snapshot(redis, SNAPSHOT_KEY, MilitarySnapshot)
    at_sea: Optional[Mapping[str, Any]] = await _snapshot(redis, NAV_WARNINGS_KEY)
    plants = await _tried("plants", _plants(db, place.plants, now), PlantHeat, heat.CREDIT) if place.plants else None
    prices: Optional[Prices] = None
    if place.fuel:
        try:
            prices = await _prices(db, place.normal.start)
        except Exception as e:
            swallowed("api.places.prices", e, logger)
    cargo_mix: Optional[CargoMix] = None
    try:
        cargo_mix = await _cargo_mix(db, place, now.date())
    except Exception as e:
        swallowed("api.places.cargo_mix", e, logger)
    return PlacePage(
        **card, box=place.box, labels=place.labels, ship_areas=list(place.ship_areas), normal_label=place.normal.label,
        recent_label=place.recent.label if place.recent else None, history=history,
        attacks=_here(attacks, place.box) if place.attack_reports else None, aircraft=layers.military(planes, now, place.box),
        jamming=layers.jamming(feeds, now, place.box), blackouts=layers.blackouts(feeds, now, place.countries), countries=place.countries,
        airspace=airspace.model_copy(update={"items": [a for a in airspace.items if set(a.zone_ids) & set(place.zone_ids)]}),
        sea_warnings=layers.sea_warnings(at_sea, now, place.box, place.zone_ids), prices=prices, plants=plants,
        cargo_mix=cargo_mix).model_dump(mode="json")


async def _map(db: Any, redis: Any) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    feeds = await _snapshot(redis, OSINT_FEEDS_REDIS_KEY)
    planes = await _snapshot(redis, SNAPSHOT_KEY, MilitarySnapshot)
    return MapLayers(attacks=await _tried("attacks", _attacks(db, now), Attack, si.INCIDENT_CREDIT), aircraft=layers.military(planes, now),
                     jamming=layers.jamming(feeds, now), airspace=await _tried("airspace", _airspace(db, now), Airspace, AIRSPACE_CREDIT),
                     blackouts=layers.blackouts(feeds, now)).model_dump(mode="json")


async def _replay(db: Any, place: sp.Place, days: int) -> Dict[str, Any]:
    note = "Ships that sent their position to a volunteer receiver. The feed never covered the strait of Hormuz itself."
    now = datetime.now(timezone.utc)
    newest = _when((await db.query(_REPLAY_NEWEST_SQL, now - timedelta(days=90)))[0]["at"])
    if newest is None:
        return Replay(read=False, note="No ship positions are stored.").model_dump(mode="json")
    start = newest - timedelta(days=days)
    south, west, north, east = place.box
    rows = await db.query(_REPLAY_SQL, timedelta(hours=REPLAY_STEP_HOURS), start, newest, south, west, north, east, REPLAY_POINTS_MAX) or []
    frames: Dict[str, List[List[float]]] = {}
    for r in rows:
        frames.setdefault(str(r["bucket"]), []).append([round(r["lon"], 3), round(r["lat"], 3), 1.0 if is_tanker(r["vessel_type"]) else 0.0])
    return Replay(read=True, start=start, end=newest, ships=len({r["mmsi"] for r in rows}), cut=len(rows) >= REPLAY_POINTS_MAX, note=note,
                  frames=[ReplayFrame(at=_when(k) or start, ships=v) for k, v in sorted(frames.items())]).model_dump(mode="json")


def _place(key: str) -> sp.Place:
    place = sp.PLACES.get(key)
    if place is None:
        raise HTTPException(status_code=404, detail="There is no page for that place.")
    return place


@router.get("", response_model=List[PlaceCard])
async def list_places(db: Any = Depends(get_db), redis: Any = Depends(get_redis_client),
                      _user: Any = Depends(require_role(Role.VIEWER))) -> Any:
    return await cached_json(getattr(redis, "raw", redis), cache_key("places"), lambda: _list(db), ttl=600, max_stale=3600)


@router.get("/map", response_model=MapLayers)
async def map_layers(db: Any = Depends(get_db), redis: Any = Depends(get_redis_client),
                     _user: Any = Depends(require_role(Role.VIEWER))) -> Any:
    return await cached_json(getattr(redis, "raw", redis), cache_key("places_map"), lambda: _map(db, redis), ttl=60, max_stale=600)


@router.get("/{key}", response_model=PlacePage)
async def read_place(key: str, db: Any = Depends(get_db), redis: Any = Depends(get_redis_client),
                     _user: Any = Depends(require_role(Role.VIEWER))) -> Any:
    place = _place(key)
    page = await cached_json(getattr(redis, "raw", redis), cache_key("place", key=key), lambda: _page(db, redis, place), ttl=120, max_stale=900)
    # The two answers are stored for different lengths of time. The verdict comes from the shared one, so no two pages show different verdicts.
    card = next(c for c in await place_cards(db, redis) if c.key == key)
    return {**page, **card.model_dump(mode="json")}


@router.get("/plants/{plant}/picture", response_class=Response)
async def plant_picture(plant: str, db: Any = Depends(get_db), _user: Any = Depends(require_role(Role.VIEWER))) -> Response:
    rows = await db.query(_PLANT_PICTURE_SQL, plant)
    if not rows:
        raise HTTPException(status_code=404, detail="No picture of that plant is stored.")
    return Response(content=bytes(rows[0]["picture"]), media_type="image/png", headers={"Cache-Control": "private, max-age=3600"})


@router.get("/{key}/replay", response_model=Replay)
async def replay_place(key: str, days: int = Query(7, ge=1, le=REPLAY_DAYS_MAX), db: Any = Depends(get_db),
                       redis: Any = Depends(get_redis_client), _user: Any = Depends(require_role(Role.VIEWER))) -> Any:
    place = _place(key)
    return await cached_json(getattr(redis, "raw", redis), cache_key("place_replay", key=key, days=days),
                             lambda: _replay(db, place, days), ttl=6 * 3600, max_stale=24 * 3600)
