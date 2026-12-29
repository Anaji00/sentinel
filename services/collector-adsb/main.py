"""
services/collector-adsb/main.py
 
ADS-B AVIATION COLLECTOR
========================
Polls the OpenSky Network REST API for aircraft state vectors.
Covers defined geographic watch zones.
Pushes RawEvents to Kafka topic: raw.aviation
 
Official API: https://openskynetwork.github.io/opensky-api/rest.html
  - Endpoint: GET https://opensky-network.org/api/states/all
  - Auth: OAuth2 Bearer token (new accounts)
  - Rate limits:
      Anonymous:    400 credits/day,  10s minimum between requests
      Registered:  4000 credits/day,   5s minimum
      Contributing: 8000 credits/day,  1s minimum
  - State vectors are arrays — positional indexing documented below
 
State vector field positions:
  [0]  icao24         ICAO 24-bit transponder hex  (unique aircraft ID)
  [1]  callsign       flight number / callsign
  [2]  origin_country country of registration
  [3]  time_position  Unix timestamp of last position update
  [4]  last_contact   Unix timestamp of last any contact
  [5]  longitude      decimal degrees, nullable
  [6]  latitude       decimal degrees, nullable
  [7]  baro_altitude  meters, nullable
  [8]  on_ground      bool
  [9]  velocity       m/s ground speed, nullable
  [10] true_track     degrees clockwise from north
  [11] vertical_rate  m/s climb/descent
  [12] sensors        sensor IDs (own sensors only)
  [13] geo_altitude   meters, nullable
  [14] squawk         transponder code (7500/7600/7700 = emergency)
  [15] spi            special purpose indicator
  [16] position_source 0=ADS-B, 1=ASTERIX, 2=MLAT
"""
import asyncio
import aiohttp
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple
 
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")
 
from shared.utils import collection_switches, opensky_credits
from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("collector.adsb", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils.area_silence import AreaListener, around, count_in
from shared.utils.aviation_behavior import (
    AirspaceDiversionDetector,
    MILITARY_THEATERS,
    MIL_FEED_URLS,
    OrbitTracker,
    TheaterSurgeDetector,
    parse_readsb_v2_aircraft,
    point_in_ring,
)
from shared.utils.aviation_registry import AircraftClassification, AviationRegistry
from shared.utils.corpjet_osint import CorporateJetTracker
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.military_aircraft import SNAPSHOT_KEY, SNAPSHOT_TTL_SEC, MilitaryAircraft, MilitarySnapshot, from_parsed
from shared.utils.source_freshness import mark_source_filtered
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.tasks import safe_create_task

OPENSKY_CLIENT_ID = os.getenv("OPENSKY_CLIENT_ID")
OPENSKY_CLIENT_SECRET = os.getenv("OPENSKY_CLIENT_SECRET")
OPENSKY_TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
OPENSKY_API_BASE = "https://opensky-network.org/api"

EMERGENCY_SQUAWKS = {"7500", "7600", "7700"}

# The zones a position has to be inside to be published at all.
#
# These twelve boxes were declared "for precise event tagging" and used for
# exactly one thing: printing their own count in a startup log line. Nothing
# was tagged with them, and every state vector in the three macro regions was
# published regardless of where it was.
#
# Measured over two days, that was 90,108 flight events, 36,178 of them with no
# squawk at all, which the gap detector turned into 10,370 `flight_dark` events
# in 48 hours -- enough for this audit to record a live scenario headlined
# "flight_dark: Unknown ~~ flight_dark: Unknown ~~ flight_dark: Unknown". A
# stream whose subjects cannot be resolved is not intelligence, and it was
# crowding every correlation window it entered.
#
# So the list now does the job it was declared for. Narrowed to the chokepoints
# and the active conflict airspace -- the places whose aircraft can correlate
# with something this platform also watches by sea -- which is roughly a
# seventh of the macro-region area the sweep still covers for emergencies.
WATCH_ZONES = [
    ("Strait of Hormuz",   24.0, 27.0,  56.0,  60.0),
    ("Bab-el-Mandeb",      11.5, 13.5,  43.0,  45.5),
    ("Taiwan Strait",      22.0, 26.0, 119.0, 122.5),
    ("Black Sea",          40.5, 46.5,  27.5,  41.5),
    ("Ukrainian Airspace", 44.0, 52.5,  22.0,  40.5),
]

# Kept rather than deleted: national airspaces are tracking rather than anomaly
# detection, and Iranian and Saudi between them are most of the Middle East
# macro box -- publishing inside them would have left the volume roughly where
# it was. The coordinates are here so restoring one is a one-line edit.
RETIRED_ZONES = [
    ("Strait of Malacca",   1.0,  6.0, 103.0, 105.0),
    ("South China Sea",     5.0, 22.0, 109.0, 121.0),
    ("Red Sea",            29.8, 31.5,  32.2,  44.0),
    ("Caspian Sea",         36.0, 47.0,  46.0,  54.0),
    ("Iranian Airspace",   24.0, 40.0,  44.0,  63.0),
    ("Israeli Airspace",   29.0, 33.0,  34.0,  36.0),
    ("Saudi Airspace",     16.0, 32.0,  34.0,  56.0),
]


def zone_for(latitude, longitude):
    """The watch zone containing this position, or None.

    None means the aircraft is inside a macro sweep box but outside everywhere
    this platform is actually watching, and its position is not published.
    """
    if latitude is None or longitude is None:
        return None
    for name, lamin, lamax, lomin, lomax in WATCH_ZONES:
        if lamin <= latitude <= lamax and lomin <= longitude <= lomax:
            return name
    return None

# Consolidated Macro-Regions to minimize API call count & credit consumption
MACRO_REGIONS = [
    ("Middle East & Red Sea", 11.5, 47.0,  32.0, 63.0),
    ("Europe & Black Sea",    40.0, 53.0,  22.0, 42.0),
    ("Asia Pacific",           1.0, 26.0, 103.0, 123.0),
]

# Aviation is an anomaly feed, not a tracking feed. At a 30s sweep it produced
# 1,108 events/min -- more than the entire enrichment tier could consume (12/s)
# on its own, starving news, filings and market data behind a queue of routine
# position fixes that the enricher itself caps at 0.15 anomaly and treats as
# uninteresting. Five minutes still catches what this platform acts on:
# emergency squawks, sanctioned operators, and dark-flight gaps (which read
# `aircraft:last_seen`, held for 24h, so a longer sweep does not blind them).
POLL_INTERVAL = int(os.getenv("ADSB_POLL_INTERVAL_SEC", "300"))
# ── AUTH ──────────────────────────────────────────────────────────────────────

class OpenSkyAuth:
    """
    OAuth2 client credentials flow.
    Token expires every 30 minutes — auto-refreshes 60s before expiry.
    Falls back to anonymous (no token) if credentials not configured.
    """
    def __init__(self):
        self._token: Optional[str] = None
        self._expires_at: float = 0.0
    async def get_token(self, session: aiohttp.ClientSession) -> Optional[str]:
        if not OPENSKY_CLIENT_ID or not OPENSKY_CLIENT_SECRET:
            logger.warning("OpenSky credentials not set. Using anonymous access (limited rate).")
            return None
        
        if time.time() < self._expires_at - 60:
            return self._token  # Still valid
        
        logger.info("Refreshing OpenSky OAuth2 token...")

        try:
            async with session.post(
                OPENSKY_TOKEN_URL,
                data = {
                    "grant_type": "client_credentials",
                    "client_id": OPENSKY_CLIENT_ID,
                    "client_secret": OPENSKY_CLIENT_SECRET,
                },
                headers = {"Content-Type": "application/x-www-form-urlencoded"},
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    self._token = data["access_token"]
                    self._expires_at = time.time() + data.get("expires_in", 1800)  # Default to 30 mins if not provided 
                    logger.info("OpenSky token refreshed successfully.")
                    return self._token
                else:
                    text = await resp.text()
                    logger.error(f"Failed to refresh OpenSky token: {resp.status} {text[:200]}")

        except Exception as e:
            logger.error(f"Error during OpenSky token refresh: {e}")
            return None  # Fallback to anonymous

# ── STATE VECTOR PARSER ───────────────────────────────────────────────────────

def parse_state_vector(state: list) -> Optional[dict]:
    """
    Convert OpenSky state vector array to named dict immediately.
    State vectors use positional indexing — extract to named fields
    at the boundary so downstream code never uses magic indices.
    Returns None if the array is too short.
    """
    if len(state) < 17:
        logger.warning(f"Received malformed state vector (expected 17 fields, got {len(state)}): {state}")
        return None
    
    return {
        "icao24":          state[0],
        "callsign":        (state[1] or "").strip() or None,
        "origin_country":  state[2],
        "time_position":   state[3],   # Unix timestamp
        "last_contact":    state[4],   # Unix timestamp
        "longitude":       state[5],
        "latitude":        state[6],
        "baro_altitude":   state[7],   # meters
        "on_ground":       state[8],
        "velocity":        state[9],   # m/s
        "true_track":      state[10],  # degrees
        "vertical_rate":   state[11],  # m/s
        "geo_altitude":    state[13],  # meters (index 12 = sensors, skipped)
        "squawk":          state[14],
        "position_source": state[16],  # 0=ADS-B 1=ASTERIX 2=MLAT
    }

# ── ZONE POLLER ───────────────────────────────────────────────────────────────

OPENSKY_RATE_LIMITED_UNTIL = 0.0

# Phase 3 stateful behavioral aviation engines (never flood routine commercial fixes)
AVIATION_REGISTRY = AviationRegistry()
AVIATION_REGISTRY.load_cache()
ORBIT_TRACKER = OrbitTracker()
THEATER_SURGE_DETECTOR = TheaterSurgeDetector()
CORPJET_TRACKER = CorporateJetTracker()
AIRSPACE_DIVERSION_DETECTOR = AirspaceDiversionDetector()
AREA_LISTENER = AreaListener()


class RegionSweep(NamedTuple):
    aircraft: Dict[str, Tuple[float, float, AircraftClassification]]     # icao24 -> (lat, lon, what it is)
    commercial: Dict[str, dict]
    server_time: float


async def poll_zone(
        session: aiohttp.ClientSession,
        auth: OpenSkyAuth,
        producer: SentinelProducer,
        zone_name: str,
        lamin: float,
        lamax: float,
        lomin: float,
        lomax: float,
        redis_client=None,
    ) -> Optional[RegionSweep]:
    """One macro region: publishes its own state changes and emergencies, and returns what it saw for the checks that need every region.
    None when the region was not read, which is not the same as empty airspace."""
    global OPENSKY_RATE_LIMITED_UNTIL
    if time.time() < OPENSKY_RATE_LIMITED_UNTIL:
        return

    token = await auth.get_token(session)
    url = (
        f"{OPENSKY_API_BASE}/states/all"
        f"?lamin={lamin}&lamax={lamax}&lomin={lomin}&lomax={lomax}"
    )
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with session.get(
            url,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            remaining = resp.headers.get("X-Rate-Limit-Remaining", "?")

            if resp.status == 200:
                data = await resp.json()
                states = data.get("states") or []
                server_time = data.get("time", int(time.time()))

                if not states:
                    # An empty reply is a region not read, not an empty sky: judging it makes the area look suddenly emptied.
                    return None

                logger.debug(f"{zone_name}: {len(states)} aircraft, credits left: {remaining}")

                published = 0
                seen: Dict[str, Tuple[float, float, AircraftClassification]] = {}
                commercial_parsed: Dict[str, dict] = {}
                for state_array in states:
                    parsed = parse_state_vector(state_array)
                    if not parsed or not parsed.get("icao24") or parsed["latitude"] is None or parsed["longitude"] is None:
                        continue  # Skip malformed or positionless vectors

                    squawk = str(parsed.get("squawk") or "").strip()
                    is_emergency = squawk in EMERGENCY_SQUAWKS
                    precise_zone = zone_for(parsed["latitude"], parsed["longitude"])
                    obs_ts = float(parsed["time_position"] or server_time)

                    cls = AVIATION_REGISTRY.classify(
                        parsed["icao24"],
                        callsign=parsed.get("callsign"),
                    )
                    seen[parsed["icao24"]] = (parsed["latitude"], parsed["longitude"], cls)
                    if cls.category == "commercial":
                        commercial_parsed[parsed["icao24"]] = parsed

                    # 1. Military / tanker / ISR holding & orbit detection (state transition only)
                    orbit = ORBIT_TRACKER.observe(
                        icao24=parsed["icao24"],
                        callsign=parsed.get("callsign"),
                        classification=cls,
                        lat=parsed["latitude"],
                        lon=parsed["longitude"],
                        heading_deg=parsed.get("true_track"),
                        ts=obs_ts,
                        altitude_m=parsed.get("baro_altitude"),
                    )
                    if orbit is not None:
                        orbit_ev = RawEvent(
                            source="OpenSky",
                            occurred_at=datetime.fromtimestamp(obs_ts, tz=timezone.utc),
                            raw_payload={
                                **parsed,
                                "anomaly_kind": "orbit_loitering",
                                "zone_name": orbit.theater or precise_zone or zone_name,
                                "macro_region": zone_name,
                                "aircraft_category": cls.category,
                                "aircraft_role": cls.role,
                                "orbit": orbit.as_dict(),
                            },
                        )
                        await producer.send(topic=Topics.RAW_AVIATION, data=orbit_ev.model_dump(), key=parsed["icao24"] or "unknown")
                        published += 1
                        _collector_metrics("collector-adsb").ingested()

                    # 2. Corporate-jet M&A / activist / HQ convergence (strictly ticker-mapped jets)
                    if cls.category == "corporate_jet" and cls.ticker:
                        cj_anomalies = CORPJET_TRACKER.observe_fix(
                            icao24=parsed["icao24"],
                            tail=cls.registration or parsed.get("callsign") or parsed["icao24"],
                            owner_ticker=cls.ticker,
                            owner_confidence=cls.owner_confidence,
                            lat=parsed["latitude"],
                            lon=parsed["longitude"],
                            altitude_m=parsed.get("baro_altitude"),
                            velocity_ms=parsed.get("velocity"),
                            timestamp=obs_ts,
                            on_ground=bool(parsed.get("on_ground")),
                        )
                        for cj in cj_anomalies:
                            cj_ev = RawEvent(
                                source="OpenSky",
                                occurred_at=datetime.fromtimestamp(obs_ts, tz=timezone.utc),
                                raw_payload={
                                    **parsed,
                                    "anomaly_kind": cj.anomaly_type,
                                    "zone_name": precise_zone or zone_name,
                                    "macro_region": zone_name,
                                    "corpjet_anomaly": cj.as_dict(),
                                },
                            )
                            await producer.send(topic=Topics.RAW_AVIATION, data=cj_ev.model_dump(), key=cj.target_ticker)
                            published += 1
                            _collector_metrics("collector-adsb").ingested()

                    # 3. Never flood routine commercial passenger fixes; emergency squawks always pass
                    if not is_emergency:
                        continue

                    event = RawEvent(
                        source = "OpenSky",
                        occurred_at = datetime.fromtimestamp(parsed["time_position"] or server_time, tz=timezone.utc),
                        raw_payload = {
                            **parsed,
                            # The precise zone where there is one, so the tag
                            # names where the aircraft is rather than which
                            # sweep found it. An emergency outside every watch
                            # zone keeps the macro region, which is still true.
                            "zone_name": precise_zone or zone_name,
                            "macro_region": zone_name,
                            "aircraft_category": cls.category,
                            "aircraft_role": cls.role,
                            "is_emergency": is_emergency,
                            "emergency_type": {
                                "7500": "Hijacking",
                                "7600": "Radio Failure",
                                "7700": "General Emergency",
                            }.get(squawk) if is_emergency else None,
                        }
                    )
                    await producer.send(
                        topic = Topics.RAW_AVIATION,
                        data = event.model_dump(),
                        key = parsed["icao24"] or "unknown",
                    )
                    published += 1
                    _collector_metrics("collector-adsb").ingested()

                    if is_emergency:
                        logger.warning(
                            f"🚨 SQUAWK {squawk} in {zone_name}: "
                            f"{parsed.get('callsign', 'UNKNOWN')} "
                            f"({parsed['icao24']}) "
                            f"@ {parsed['latitude']:.3f},{parsed['longitude']:.3f}"
                        )

                # Alive, fetching, and choosing not to publish.
                #
                # Now that the publish gate exists, a quiet sweep is the normal
                # case: outside the watch zones with no emergency squawk, this
                # collector can go hours without sending anything. The freshness
                # monitor calls a source stale after six hours of silence
                # whatever its measured cadence, so without this the aviation
                # feed would report itself dead every night -- and a monitor
                # that cries wolf is how a real outage gets ignored.
                #
                # `mark_source_filtered` is the mechanism this codebase already
                # built for exactly that distinction.
                if states and published == 0 and redis_client is not None:
                    try:
                        await mark_source_filtered(redis_client, "opensky")
                    except Exception as _exc:
                        swallowed("collector_adsb.mark_filtered", _exc, logger)

                return RegionSweep(seen, commercial_parsed, float(server_time))

            elif resp.status == 429:
                wait = opensky_credits.wait_after_refusal(resp.headers)
                OPENSKY_RATE_LIMITED_UNTIL = time.time() + wait
                _collector_metrics("collector-adsb").upstream_error("opensky_429")
                logger.warning(f"OpenSky rate limited — not asking for {wait:.0f}s (credits left: {remaining})")

            elif resp.status == 401:
                logger.warning("OpenSky auth failed — forcing token refresh")
                auth._expires_at = 0.0

            else:
                logger.warning(f"OpenSky {resp.status} for {zone_name}")

    except asyncio.TimeoutError:
        logger.warning(f"Timeout polling {zone_name}")
    except Exception as e:
        logger.error(f"Error polling {zone_name}: {e}", exc_info=True)
    return None

async def poll_military_v2(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    *,
    urls: Sequence[str] = MIL_FEED_URLS,
    redis_client: Any = None,
) -> Optional[Dict[str, Tuple[float, float, AircraftClassification]]]:
    """Poll free unfiltered community `/v2/mil` feeds (adsb.lol / airplanes.live / adsb.fi).

    Zero OpenSky credit burn; captures LADD/PIA-blocked tankers and ISR aircraft and feeds
    `ORBIT_TRACKER` + `THEATER_SURGE_DETECTOR`. None when every feed failed.
    """
    if os.getenv("ADSB_MIL_V2_ENABLED", "1").strip() == "0":
        return None
    now_ts = time.time()
    for url in urls:
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    continue
                payload = await resp.json(content_type=None)
        except Exception as exc:
            swallowed("collector_adsb.mil_v2", exc, logger)
            continue

        aircraft_list = parse_readsb_v2_aircraft(payload, server_time=now_ts)
        seen: Dict[str, Tuple[float, float, AircraftClassification]] = {}
        read_at = datetime.fromtimestamp(now_ts, tz=timezone.utc)
        shown: List[MilitaryAircraft] = []
        for parsed in aircraft_list:
            cls = AVIATION_REGISTRY.classify(
                parsed["icao24"],
                callsign=parsed.get("callsign"),
                icao_type=parsed.get("icao_type"),
            )
            if not cls.is_military:
                # `/v2/mil` endpoints pre-filter military traffic; preserve military flag even if not in plane-alert-db
                cls = AircraftClassification(
                    icao24=cls.icao24,
                    category="military",
                    role=cls.role or "military_other",
                    operator=cls.operator or (parsed.get("origin_country") or "Military"),
                    registration=cls.registration or (parsed.get("registration") or ""),
                    aircraft_type=cls.aircraft_type,
                    icao_type=parsed.get("icao_type") or cls.icao_type,
                    is_military=True,
                    is_tanker_or_isr=cls.is_tanker_or_isr,
                    is_airlift=cls.is_airlift,
                )
            seen[parsed["icao24"]] = (parsed["latitude"], parsed["longitude"], cls)
            obs_ts = float(parsed.get("time_position") or now_ts)
            orbit = ORBIT_TRACKER.observe(
                icao24=parsed["icao24"],
                callsign=parsed.get("callsign"),
                classification=cls,
                lat=parsed["latitude"],
                lon=parsed["longitude"],
                heading_deg=parsed.get("true_track"),
                ts=obs_ts,
                altitude_m=parsed.get("baro_altitude"),
            )
            if orbit is not None:
                orbit_ev = RawEvent(
                    source="adsb_mil_v2",
                    occurred_at=datetime.fromtimestamp(obs_ts, tz=timezone.utc),
                    raw_payload={
                        **parsed,
                        "anomaly_kind": "orbit_loitering",
                        "zone_name": orbit.theater or zone_for(parsed["latitude"], parsed["longitude"]) or "Global",
                        "aircraft_category": cls.category,
                        "aircraft_role": cls.role,
                        "orbit": orbit.as_dict(),
                    },
                )
                await producer.send(topic=Topics.RAW_AVIATION, data=orbit_ev.model_dump(), key=parsed["icao24"])
                _collector_metrics("collector-adsb").ingested()
            on_map = from_parsed(parsed, role=cls.role, operator=cls.operator, type_name=cls.aircraft_type,
                                 circling=ORBIT_TRACKER.is_circling(parsed["icao24"]), read_at=read_at)
            if on_map is not None:
                shown.append(on_map)
        if redis_client is not None:
            try:
                await getattr(redis_client, "raw", redis_client).set(
                    SNAPSHOT_KEY, MilitarySnapshot(read_at=read_at, aircraft=shown).model_dump_json(), ex=SNAPSHOT_TTL_SEC)
            except Exception as exc:
                swallowed("collector_adsb.mil_snapshot", exc, logger)
        return seen
    return None


def _around_corridor(ring: Sequence[Sequence[float]], positions: Sequence[Tuple[float, float]]) -> int:
    """Aircraft near the corridor but not in it: where its traffic goes when it closes."""
    if len(ring) < 3:
        return 0
    south, west, north, east = around(ring)
    return sum(1 for lat, lon in positions if south <= lat <= north and west <= lon <= east and not point_in_ring(lat, lon, ring))


async def check_full_sweep(
    producer: SentinelProducer,
    regions: Sequence[Optional[RegionSweep]],
    *,
    mil_extra: Optional[Mapping[str, Tuple[float, float, AircraftClassification]]] = None,
    mil_read: bool = True,
) -> int:
    """Military theater surges and emptied corridors, judged once on every region together. Run per region, each theater and corridor
    outside that region counted zero: baselines fell and corridors looked emptied (5 Dec 2026). A sweep with a region missing is skipped
    for the same reason."""
    read = [r for r in regions if r is not None]
    if not read or len(read) < len(regions):
        dropped("collector_adsb.partial_sweep", "a region was not read; theater and corridor checks skipped", logger)
        _collector_metrics("collector-adsb").rejected("partial_sweep")
        return 0
    aircraft: Dict[str, Tuple[float, float, AircraftClassification]] = {}
    commercial: Dict[str, dict] = {}
    for r in read:                                       # an aircraft in two regions counts once
        aircraft.update(r.aircraft)
        commercial.update(r.commercial)
    # OpenSky's own aircraft only: the military feeds have other receivers, so they say nothing about OpenSky's.
    positions = [(lat, lon) for lat, lon, _ in aircraft.values()]
    by_area = collection_switches.on(collection_switches.AREA_SILENCE)
    quiet = {t for t, (south, north, west, east) in MILITARY_THEATERS.items()
             if AREA_LISTENER.listen(f"theater:{t}", count_in((south, west, north, east), positions)) in ("quiet", "relearn")}
    if quiet:
        dropped("collector_adsb.theater_not_heard", "OpenSky hears less than half its usual aircraft in a theater", logger,
                detail=f"{', '.join(sorted(quiet))}; {'surge check skipped' if by_area else 'only noted, AREA_SILENCE_CHECK is off'}")
    if mil_extra:
        aircraft.update(mil_extra)
    at = max(r.server_time for r in read)
    found = [("theater_military_surge", s.theater, "theater_surge", s.as_dict())
             for s in THEATER_SURGE_DETECTOR.evaluate_sweep(list(aircraft.values()), ts=at, not_heard=quiet if by_area else ())] if mil_read else []
    if not mil_read:                                     # a count without the military feeds would lower the baseline
        dropped("collector_adsb.mil_feeds_down", "no military feed was read; theater surge check skipped", logger)
    for corridor, ring in list(AIRSPACE_DIVERSION_DETECTOR.polygons.items()):
        hearing = AREA_LISTENER.listen(f"corridor:{corridor}", _around_corridor(ring, positions))
        if by_area and hearing == "relearn":
            AIRSPACE_DIVERSION_DETECTOR.forget(corridor)
        div = AIRSPACE_DIVERSION_DETECTOR.evaluate_corridor(corridor, list(commercial.values()), ts=at,
                                                            update_baseline=not (by_area and hearing == "quiet"))
        if div is not None and hearing != "heard":
            dropped("collector_adsb.corridor_not_heard", "the airspace around an emptied corridor does not show that the area is still heard", logger,
                    detail=f"{corridor}; {'withheld' if by_area else 'sent, AREA_SILENCE_CHECK is off'}", variant=hearing)
            if by_area:
                continue
        if div is not None:
            found.append(("airspace_diversion", corridor, "airspace_diversion", div.as_dict()))
    for kind, place, field, detail in found:
        event = RawEvent(source="OpenSky", occurred_at=datetime.fromtimestamp(at, tz=timezone.utc),
                         raw_payload={"anomaly_kind": kind, "zone_name": place, field: detail})
        await producer.send(topic=Topics.RAW_AVIATION, data=event.model_dump(), key=place)
        _collector_metrics("collector-adsb").ingested()
    return len(found)

# ── MAIN COLLECTION LOOP ──────────────────────────────────────────────────────

async def collect(producer: SentinelProducer, redis_client=None):
    auth = OpenSkyAuth()
    connector = aiohttp.TCPConnector(limit=10, ttl_dns_cache=300)  # Limit concurrent connections
    async with aiohttp.ClientSession(connector=connector) as session:
        while True:
            if AVIATION_REGISTRY.needs_refresh():
                await AVIATION_REGISTRY.sync_plane_alert_db(session)
            regions: List[Optional[RegionSweep]] = []
            for zone_name, lamin, lamax, lomin, lomax in MACRO_REGIONS:
                swept = await poll_zone(
                    session, auth, producer,
                    zone_name, lamin, lamax, lomin, lomax,
                    redis_client=redis_client,
                )
                regions.append(swept)
                await asyncio.sleep(5)  # Space out zone polls to respect rate limits

            mil_extra = await poll_military_v2(session, producer, redis_client=redis_client)
            try:
                await check_full_sweep(producer, regions, mil_extra=mil_extra, mil_read=mil_extra is not None)
            except Exception as _exc:
                swallowed("collector_adsb.sweep_checks", _exc, logger)

            pause = float(POLL_INTERVAL)
            if collection_switches.on(collection_switches.OPENSKY_PACE):
                pause = opensky_credits.sweep_interval([box[1:] for box in MACRO_REGIONS], bool(OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET), pause)
            logger.info(f"Completed sweep of all {len(MACRO_REGIONS)} consolidated regions. Sleeping for {pause:.0f}s...")
            await asyncio.sleep(pause)

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL  ADS-B Collector")
    logger.info(
        "Publishing: emergency squawks anywhere in %s macro sweeps, plus all "
        "traffic in %s watch zones (%s retired)  |  Poll interval: %ss",
        len(MACRO_REGIONS), len(WATCH_ZONES), len(RETIRED_ZONES), POLL_INTERVAL,
    )
    logger.info(f"Auth: {'OAuth2' if OPENSKY_CLIENT_ID else 'Anonymous (400 credits/day)'}")
    logger.info("=" * 60)
 
    producer = SentinelProducer(service_name="collector-adsb")
    await producer.start()
    hb_task = None
    try:
        redis = await get_redis()
        # Throughput counters. The heartbeat proves this process is alive;
        # these prove it is still producing.
        metrics = _collector_metrics("collector-adsb")
        await metrics.start(redis)
        hb_task = safe_create_task(start_heartbeat_task(redis, "collector-adsb"))
        await collect(producer, redis_client=redis)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        if hb_task: hb_task.cancel()
        await producer.close()
 
 
if __name__ == "__main__":
    from shared.utils.shutdown import run_service
    run_service(main())   
       