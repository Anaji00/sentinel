"""
services/collector-geo/main.py

Phase 4 Multi-Modal Ground-Truth Geo Collector:
  - NASA FIRMS VIIRS NRT thermal detections (`FIRMS_MAP_KEY` or `NASA_FIRMS_MAP_KEY`) inside
    geo-fenced `infra_assets` polygons with 90-day seasonal flare suppression.
  - Keyless USGS M >= 5.0 earthquake feed matched spatially against
    semiconductor fabs, container ports, mines, refineries, and LNG terminals.
  - Optional ACLED live conflict feed (`ACLED_API_KEY` + `ACLED_EMAIL`).
  - Computes and persists the rolling Country & Chokepoint Intelligence Index
    (`COUNTRY_RISK_KEY`) to Redis for GlobalMap, OsintThreatMatrix, and AnalystAgent.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.db import get_redis
from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.utils.chokepoints import poll_portwatch_chokepoints
from shared.utils.country_risk import compute_country_risk_index, persist_country_risk
from shared.utils.geo_ground_truth import (
    FIRMS_API_BASE,
    FIRMS_BASELINE_DAYS,
    FirmsBaselineTracker,
    FirmsDetection,
    GroundTruthEvent,
    ground_truth_key,
    normalize_usgs_quake,
    parse_firms_csv,
    site_totals,
)
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.feed_status import failing_feeds, http_reason, next_status
from shared.utils.heartbeat import touch_heartbeat
from shared.utils.infra_assets import get_asset_index
from shared.utils.logging import setup_sentinel_logging
from shared.utils.osint_feeds import (
    EONET_GEOJSON_URL,
    GDACS_SEARCH_URL,
    GPSJAM_DATA_BASE_URL,
    GPSJAM_MANIFEST_URL,
    IODA_ALERTS_URL,
    OSINT_FEEDS_REDIS_KEY,
    OSINT_FEEDS_TTL_SEC,
    RELIEFWEB_DISASTERS_URL,
    SWPC_ALERTS_URL,
    SWPC_KP_URL,
    SWPC_SCALES_URL,
    is_geomagnetic_interference_active,
    parse_eonet_geojson,
    parse_gdacs_geojson,
    parse_gpsjam_daily_csv,
    parse_gpsjam_manifest,
    parse_ioda_alerts,
    parse_reliefweb_disasters,
    parse_swpc_alerts,
    parse_swpc_kp_index,
    parse_swpc_scales,
)
from shared.utils.quiet_failures import dropped, swallowed

logger = setup_sentinel_logging("collector.geo", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

FIRMS_MAP_KEY = (os.getenv("FIRMS_MAP_KEY") or os.getenv("NASA_FIRMS_MAP_KEY") or "").strip()
# S-NPP's near-real-time feed stopped updating on 2 Nov 2026.
FIRMS_SENSOR = os.getenv("FIRMS_SENSOR", "VIIRS_NOAA20_NRT")
# A site raises nothing until this many days of its own readings exist: without them a refinery's usual flare looks like a fire.
FIRMS_MIN_BASELINE_DAYS = 7
FIRMS_BASELINE_KEY = "sentinel:geo:firms:baseline"      # hash: site -> JSON {"day", "last": [frp, n], "history": [[frp, n], ...]}
SEEN_PREFIX = "sentinel:geo:seen:"
SEEN_TTL_SEC = 8 * 86400
USGS_FEED_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson"
POLL_INTERVAL_SEC = int(os.getenv("GEO_POLL_INTERVAL_SEC", "900"))
PORTWATCH_INTERVAL_SEC = int(os.getenv("PORTWATCH_POLL_INTERVAL_SEC", str(6 * 3600)))
PORTWATCH_RETRY_SEC = 3600       # after a refusal; every 15 minutes kept the site refusing (HTTP 429)
OSINT_FEEDS_INTERVAL_SEC = int(os.getenv("GEO_OSINT_FEEDS_INTERVAL_SEC", "3600"))
# ReliefWeb refuses every app name it has not approved (since 1 Nov 2025). Empty: the feed is not asked, and says it is not set up.
RELIEFWEB_APPNAME = os.getenv("RELIEFWEB_APPNAME", "").strip()
IODA_WINDOW_SEC = 86400
IODA_PAGE_ROWS = 1000
IODA_MAX_PAGES = 4
# Every red cell is kept, and yellow ones up to this many in all: a map of one strait needs its own cells, not the world's worst hundred.
GPSJAM_CELLS_KEPT = 1500
IODA_ALERTS_KEPT = 200


# Feeds that failed two polls or more in a row, for the heartbeat.
FAILING_FEEDS: Dict[str, str] = {}


async def poll_usgs_earthquakes(session: aiohttp.ClientSession) -> List[GroundTruthEvent]:
    """Fetch keyless USGS M>=5.0 quakes near mapped industrial infrastructure."""
    out: List[GroundTruthEvent] = []
    index = get_asset_index()
    try:
        async with session.get(USGS_FEED_URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status != 200:
                dropped("collector.geo.usgs", f"HTTP {resp.status}", logger)
                _collector_metrics("collector-geo").rejected("usgs_http")
                return out
            payload = await resp.json()
    except Exception as exc:
        swallowed("collector.geo.usgs", exc, logger)
        return out

    for feat in payload.get("features") or []:
        ev = normalize_usgs_quake(feat, index=index)
        if ev is not None:
            out.append(ev)
    return out


async def fetch_firms(session: aiohttp.ClientSession, *, map_key: Optional[str] = None) -> Optional[List[FirmsDetection]]:
    """The last day's detections, or None when the feed could not be read (which is not a day without fire)."""
    key = (map_key if map_key is not None else FIRMS_MAP_KEY).strip()
    if not key:
        return None
    url = f"{FIRMS_API_BASE}/{key}/{FIRMS_SENSOR}/world/1"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status != 200:
                dropped("collector.geo.firms", f"HTTP {resp.status}", logger)
                _collector_metrics("collector-geo").rejected("firms_http")
                return None
            csv_text = await resp.text()
    except Exception as exc:
        # The address carries the key, so only the kind of failure is recorded.
        dropped("collector.geo.firms", f"request failed: {type(exc).__name__}", logger)
        _collector_metrics("collector-geo").rejected("firms_request")
        return None
    return await asyncio.to_thread(parse_firms_csv, csv_text)


async def poll_firms_thermal(
    session: aiohttp.ClientSession,
    tracker: FirmsBaselineTracker,
    redis_client: Any = None,
    *,
    map_key: Optional[str] = None,
) -> List[GroundTruthEvent]:
    """Thermal spikes at mapped sites that have a baseline of their own; each finished day's reading joins that baseline."""
    detections = await fetch_firms(session, map_key=map_key)
    if detections is None or redis_client is None:
        return []
    raw = getattr(redis_client, "raw", redis_client)
    today = datetime.now(timezone.utc).date().isoformat()
    stored = {(k.decode() if isinstance(k, bytes) else k): json.loads(v)
              for k, v in (await raw.hgetall(FIRMS_BASELINE_KEY) or {}).items()}
    alerts = tracker.evaluate_detections(detections, update_baseline=False)
    alerted = {a for ev in alerts for a in ev.asset_ids}
    ready, updates = set(), {}
    for asset_id, (frp, count) in site_totals(detections, tracker.index).items():
        state = stored.get(asset_id) or {"day": today, "last": None, "history": []}
        if state["day"] != today and state["last"] is not None:
            state["history"] = (state["history"] + [state["last"]])[-FIRMS_BASELINE_DAYS:]
            tracker.seed_site_baseline(asset_id, [state["last"][0]], [state["last"][1]])
        if len(state["history"]) >= FIRMS_MIN_BASELINE_DAYS:
            ready.add(asset_id)
        # While a site has too little history every day counts; afterwards a day that alerted stays out of its usual level.
        keep = asset_id not in ready or asset_id not in alerted
        state.update(day=today, last=[round(frp, 2), count] if keep else None)
        updates[asset_id] = json.dumps(state)
    if updates:
        await raw.hset(FIRMS_BASELINE_KEY, mapping=updates)
    return [ev for ev in alerts if set(ev.asset_ids) & ready]


async def load_firms_baseline(redis_client: Any, tracker: FirmsBaselineTracker) -> int:
    """Seed the tracker from the stored daily readings, so a restart does not start the learning period again."""
    raw = getattr(redis_client, "raw", redis_client)
    loaded = 0
    for key, value in (await raw.hgetall(FIRMS_BASELINE_KEY) or {}).items():
        history = json.loads(value).get("history") or []
        if history:
            tracker.seed_site_baseline(key.decode() if isinstance(key, bytes) else key,
                                       [h[0] for h in history], [h[1] for h in history])
            loaded += 1
    return loaded


async def publish_ground_truth(producer: SentinelProducer, events: List[GroundTruthEvent], redis_client: Any = None) -> int:
    """Send each finding once: the quake feed and the fire feed repeat what they said on the last sweep."""
    sent = 0
    store = getattr(redis_client, "raw", redis_client) if redis_client is not None else None
    for ev in events:
        marker = f"{SEEN_PREFIX}{ground_truth_key(ev)}"
        if store is not None and not await store.set(marker, "1", nx=True, ex=SEEN_TTL_SEC):
            continue
        raw = RawEvent(
            source=ev.source,
            occurred_at=datetime.fromisoformat(ev.occurred_at.replace("Z", "+00:00")),
            raw_payload=ev.as_dict(),
        )
        try:
            await producer.send(topic=Topics.RAW_NEWS, data=raw.model_dump(), key=ev.iso3 or "GLOBAL")
        except Exception:
            if store is not None:
                await store.delete(marker)
            raise
        _collector_metrics("collector-geo").ingested(source=ev.source)
        sent += 1
    return sent


async def run_sweep(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    redis_client: Any,
    tracker: FirmsBaselineTracker,
) -> Dict[str, int]:
    quakes = await poll_usgs_earthquakes(session)
    thermals = await poll_firms_thermal(session, tracker, redis_client)
    all_events = quakes + thermals
    sent = await publish_ground_truth(producer, all_events, redis_client)

    # Aggregate into Country & Chokepoint Intelligence Index
    asset_index = get_asset_index()
    by_iso: Dict[str, Dict[str, float]] = {}
    for ev in all_events:
        slot = by_iso.setdefault(ev.iso3, {"thermal_z": 0.0, "max_mag": 0.0, "maritime_z": 0.0})
        if ev.source == "nasa_firms":
            slot["thermal_z"] = max(slot["thermal_z"], float(ev.metadata.get("frp_z") or 0.0))
        elif ev.source == "usgs":
            slot["max_mag"] = max(slot["max_mag"], float(ev.metadata.get("magnitude") or 0.0))

    scores = []
    for iso, vals in by_iso.items():
        mapped_assets = asset_index.assets_by_iso3(iso)
        label = f"{iso} ({len(mapped_assets)} mapped assets)" if mapped_assets else iso
        scores.append(
            compute_country_risk_index(
                key=iso,
                name=label,
                infra_thermal_max_z=vals["thermal_z"],
                usgs_max_magnitude=vals["max_mag"],
                maritime_zscore=vals["maritime_z"],
            )
        )
    if scores and redis_client is not None:
        await persist_country_risk(redis_client, scores)
    return {"quakes": len(quakes), "thermals": len(thermals), "published": sent}


async def poll_portwatch_if_due(
    session: aiohttp.ClientSession,
    redis_client: Any,
    last_polled_ts: Optional[float],
    now_ts: float,
) -> Optional[float]:
    """Poll keyless IMF PortWatch chokepoints on a 6-hour cadence, an hour after a failure; returns updated timestamp."""
    if last_polled_ts is not None and (now_ts - last_polled_ts) < PORTWATCH_INTERVAL_SEC:
        return last_polled_ts
    try:
        anomalies = await poll_portwatch_chokepoints(session, redis_client=redis_client)
        logger.info("collector-geo PortWatch poll: %d chokepoints assessed", len(anomalies))
        return now_ts
    except Exception as exc:
        swallowed("collector.geo.portwatch", exc, logger)
        return now_ts - max(0, PORTWATCH_INTERVAL_SEC - PORTWATCH_RETRY_SEC)


# Which requests each feed of the snapshot depends on.
OSINT_FEED_REQUESTS: Dict[str, tuple] = {
    "ioda": ("ioda",), "gdacs": ("gdacs",), "swpc": ("swpc_scales", "swpc_kp", "swpc_alerts"), "eonet": ("eonet",),
    "reliefweb": ("reliefweb",), "gpsjam": ("gpsjam_manifest", "gpsjam_daily"),
}


async def _feed_statuses(store: Any, errors: Dict[str, str]) -> Dict[str, Dict[str, Any]]:
    """Each feed's status after this poll, carried on from the stored snapshot so "failing since" survives a restart."""
    previous: Dict[str, Any] = {}
    if store is not None:
        try:
            blob = await store.get(OSINT_FEEDS_REDIS_KEY)
            previous = (json.loads(blob).get("feeds") or {}) if blob else {}
        except Exception as exc:
            swallowed("collector.geo.feed_status", exc, logger)
    now = datetime.now(timezone.utc)
    out: Dict[str, Dict[str, Any]] = {}
    for feed, labels in OSINT_FEED_REQUESTS.items():
        off = "RELIEFWEB_APPNAME is not set: ReliefWeb needs an app name it has approved" if feed == "reliefweb" and not RELIEFWEB_APPNAME else None
        out[feed] = next_status(previous.get(feed), now, error=next((errors[n] for n in labels if n in errors), None), not_set_up=off)
    return out


async def poll_global_osint_feeds(
    session: aiohttp.ClientSession,
    redis_client: Any = None,
) -> Dict[str, Any]:
    """Poll the 6 free global OSINT feeds (IODA, GPSJam, GDACS, NOAA SWPC, NASA EONET, ReliefWeb)
    and persist a unified snapshot to Redis (`OSINT_FEEDS_REDIS_KEY`)."""
    now_iso = datetime.now(timezone.utc).isoformat()
    timeout = aiohttp.ClientTimeout(total=25)
    errors: Dict[str, str] = {}

    async def _refused(resp: Any, label: str) -> None:
        errors[label] = http_reason(resp.status, await resp.text())
        dropped(f"collector.geo.{label}", f"HTTP {resp.status}", logger, detail=errors[label])
        _collector_metrics("collector-geo").rejected(f"{label}_http")

    def _failed(exc: Exception, label: str) -> None:
        errors[label] = f"request failed: {type(exc).__name__}"
        swallowed(f"collector.geo.{label}", exc, logger)

    async def _get_json(url: str, label: str, *, params: Optional[Dict[str, str]] = None) -> Any:
        try:
            async with session.get(url, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    await _refused(resp, label)
                    return None
                return await resp.json(content_type=None)
        except Exception as exc:
            _failed(exc, label)
            return None

    async def _get_text(url: str, label: str) -> Optional[str]:
        try:
            async with session.get(url, timeout=timeout) as resp:
                if resp.status != 200:
                    await _refused(resp, label)
                    return None
                return await resp.text()
        except Exception as exc:
            _failed(exc, label)
            return None

    # 1. Georgia Tech IODA Internet Outage Alerts
    # The window is required: without `from` and `until` the API answers 400. Rows come oldest first, so a full page means newer ones follow.
    until = int(datetime.now(timezone.utc).timestamp())
    ioda_rows: List[Any] = []
    for page in range(IODA_MAX_PAGES):
        ioda_raw = await _get_json(IODA_ALERTS_URL, "ioda", params={
            "from": str(until - IODA_WINDOW_SEC), "until": str(until), "entityType": "country",
            "limit": str(IODA_PAGE_ROWS), "page": str(page)})
        rows = ioda_raw.get("data") if isinstance(ioda_raw, dict) else None
        if not isinstance(rows, list):
            errors.setdefault("ioda", "the answer holds no list of alerts")
            break
        ioda_rows += rows
        if len(rows) < IODA_PAGE_ROWS:
            break
    ioda_alerts = [] if "ioda" in errors else [a for a in parse_ioda_alerts({"data": ioda_rows}) if a["entity_type"] == "country"]

    # 2. GDACS Multi-Hazard Disasters (Orange/Red)
    gdacs_raw = await _get_json(GDACS_SEARCH_URL, "gdacs", params={"alertlevel": "red;orange", "eventlist": "EQ;TC;FL;VO;DR;WF"})
    gdacs_events = parse_gdacs_geojson(gdacs_raw or {}) if isinstance(gdacs_raw, dict) else []

    # 3. NOAA SWPC Space Weather (Scales, Kp, Alerts) — flags natural solar GNSS interference
    scales_raw = await _get_json(SWPC_SCALES_URL, "swpc_scales")
    kp_raw = await _get_json(SWPC_KP_URL, "swpc_kp")
    swpc_alerts_raw = await _get_json(SWPC_ALERTS_URL, "swpc_alerts")
    swpc_scales = parse_swpc_scales(scales_raw or {}) if isinstance(scales_raw, dict) else parse_swpc_scales({})
    swpc_kp = parse_swpc_kp_index(kp_raw or []) if isinstance(kp_raw, list) else parse_swpc_kp_index([])
    swpc_alerts = parse_swpc_alerts(swpc_alerts_raw or []) if isinstance(swpc_alerts_raw, list) else []
    solar_gnss_active = is_geomagnetic_interference_active(swpc_scales, kp_summary=swpc_kp)

    # 4. NASA EONET v3 Open Natural Events
    eonet_raw = await _get_json(EONET_GEOJSON_URL, "eonet", params={"status": "open", "days": "14"})
    eonet_events = parse_eonet_geojson(eonet_raw or {}) if isinstance(eonet_raw, dict) else []

    # 5. UN OCHA ReliefWeb v2 Disasters
    rw_raw = await _get_json(
        RELIEFWEB_DISASTERS_URL,
        "reliefweb",
        params={"appname": RELIEFWEB_APPNAME, "profile": "list", "limit": "25", "sort[]": "date.event:desc"},
    ) if RELIEFWEB_APPNAME else None
    reliefweb_disasters = parse_reliefweb_disasters(rw_raw or {}) if isinstance(rw_raw, dict) else []

    # 6. GPSJam daily H3 GNSS interference (latest date from manifest)
    gpsjam_zones: List[Dict[str, Any]] = []
    gpsjam_date: Optional[str] = None
    manifest_txt = await _get_text(GPSJAM_MANIFEST_URL, "gpsjam_manifest")
    if manifest_txt:
        dates = parse_gpsjam_manifest(manifest_txt)
        if dates:
            gpsjam_date = dates[-1]
            daily_txt = await _get_text(f"{GPSJAM_DATA_BASE_URL}/{gpsjam_date}-h3_4.csv", "gpsjam_daily")
            if daily_txt:
                gpsjam_zones = await asyncio.to_thread(parse_gpsjam_daily_csv, daily_txt)
        else:
            errors["gpsjam_manifest"] = "the manifest lists no dates"

    store = getattr(redis_client, "raw", redis_client) if redis_client is not None else None
    feeds = await _feed_statuses(store, errors)

    def _count(feed: str, n: int) -> Optional[int]:
        """None, not 0, for a feed that did not answer."""
        return n if feeds[feed]["state"] == "ok" else None

    snapshot: Dict[str, Any] = {
        "updated_at": now_iso,
        "feeds": feeds,
        "ioda_outages": ioda_alerts[:IODA_ALERTS_KEPT],
        "gdacs_disasters": gdacs_events[:40],
        "space_weather": {
            "scales": swpc_scales,
            "kp": swpc_kp,
            "alerts": swpc_alerts,
            "geomagnetic_gnss_interference": solar_gnss_active,
        },
        "eonet_events": eonet_events[:60],
        "reliefweb_disasters": reliefweb_disasters[:25],
        "gpsjam": {
            "date": gpsjam_date,
            "elevated_hexes": [z for n, z in enumerate(gpsjam_zones) if n < GPSJAM_CELLS_KEPT or z["tier"] == "red"],
            "red_count": sum(1 for z in gpsjam_zones if z.get("tier") == "red"),
            "yellow_count": sum(1 for z in gpsjam_zones if z.get("tier") == "yellow"),
            "solar_confounder_active": solar_gnss_active,
        },
        "counts": {
            "ioda": _count("ioda", len(ioda_alerts)),
            "gdacs": _count("gdacs", len(gdacs_events)),
            "eonet": _count("eonet", len(eonet_events)),
            "reliefweb": _count("reliefweb", len(reliefweb_disasters)),
            "gpsjam_elevated": _count("gpsjam", len(gpsjam_zones)),
            "swpc_alerts": _count("swpc", len(swpc_alerts)),
        },
    }

    if store is not None:
        try:
            await store.set(OSINT_FEEDS_REDIS_KEY, json.dumps(snapshot), ex=OSINT_FEEDS_TTL_SEC)
        except Exception as exc:
            swallowed("collector.geo.osint_feeds_persist", exc, logger)
    return snapshot


async def poll_osint_feeds_if_due(
    session: aiohttp.ClientSession,
    redis_client: Any,
    last_polled_ts: Optional[float],
    now_ts: float,
) -> Optional[float]:
    """Poll the 6 global OSINT feeds on an hourly cadence; returns updated timestamp."""
    if last_polled_ts is not None and (now_ts - last_polled_ts) < OSINT_FEEDS_INTERVAL_SEC:
        return last_polled_ts
    try:
        snap = await poll_global_osint_feeds(session, redis_client=redis_client)
        logger.info("collector-geo global OSINT feeds: %s", snap.get("counts"))
        FAILING_FEEDS.clear()
        FAILING_FEEDS.update(failing_feeds(snap["feeds"]))
        return now_ts
    except Exception as exc:
        swallowed("collector.geo.osint_feeds", exc, logger)
        return last_polled_ts


async def wait_beating(redis_client: Any, seconds: float) -> None:
    """Sleep between sweeps, beating each minute: the heartbeat expires after two. A hung sweep never gets here, so it still goes quiet."""
    while seconds > 0:
        await touch_heartbeat(redis_client, "collector-geo", metadata={"failing_feeds": dict(FAILING_FEEDS)})
        await asyncio.sleep(min(60.0, seconds))
        seconds -= 60.0


async def main() -> None:
    import time as _time

    producer = SentinelProducer(service_name="collector-geo")
    await producer.start()
    tracker = FirmsBaselineTracker()
    last_portwatch_ts: Optional[float] = None
    last_osint_feeds_ts: Optional[float] = None
    try:
        redis = await get_redis()
        await _collector_metrics("collector-geo").start(redis)
        await touch_heartbeat(redis, "collector-geo")
        logger.info("collector-geo: fire feed key %s; %d sites with stored baseline",
                    "set" if FIRMS_MAP_KEY else "missing", await load_firms_baseline(redis, tracker))
        async with aiohttp.ClientSession() as session:
            while True:
                try:
                    summary = await run_sweep(session, producer, redis, tracker)
                    now_m = _time.monotonic()
                    last_portwatch_ts = await poll_portwatch_if_due(
                        session, redis, last_portwatch_ts, now_m
                    )
                    last_osint_feeds_ts = await poll_osint_feeds_if_due(
                        session, redis, last_osint_feeds_ts, now_m
                    )
                    await touch_heartbeat(redis, "collector-geo", metadata={"failing_feeds": dict(FAILING_FEEDS)})
                    logger.info("collector-geo sweep: %s", summary)
                except Exception as exc:
                    swallowed("collector.geo.sweep", exc, logger)
                await wait_beating(redis, POLL_INTERVAL_SEC)
    except KeyboardInterrupt:
        logger.info("collector-geo shutting down...")
    finally:
        await producer.close()


if __name__ == "__main__":
    from shared.utils.shutdown import run_service
    run_service(main())
