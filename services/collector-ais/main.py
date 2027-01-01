"""
services/collector-ais/main.py
 
AIS MARITIME COLLECTOR
======================
Connects to aisstream.io via WebSocket.
Receives real-time AIS messages from vessels globally.
Wraps each message as a RawEvent and pushes to Kafka topic: raw.maritime
 
Official API: https://aisstream.io/documentation
  - WebSocket URL: wss://stream.aisstream.io/v0/stream
  - Auth: APIKey field in subscription message (sent within 3s of connect)
  - Subscription: BoundingBoxes (required) + optional filters
  - Message types: PositionReport, ShipStaticData
 
FIX (code review): AISstream timestamp parsing now handles both millisecond
  (3-digit) and microsecond (6-digit) fractional seconds, and also timestamps
  with no fractional part at all. Previously only %H:%M:%S.%f was tried —
  if AISstream sent milliseconds (%H:%M:%S.%3f) the parse failed silently
  and fell back to now(), corrupting all event timestamps.
"""

import asyncio
import json
import ssl
import logging
import math
import os
import sys
import time
from typing import Any, Optional
# datetime: For handling timestamps. timezone: To ensure all times are UTC.
from datetime import datetime, timezone
from pathlib import Path
# websockets: Library to handle persistent connections to the AIS data stream.
import websockets
from dotenv import load_dotenv


# Setup the project root path so we can import 'shared' modules like shared.kafka
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

# Import our shared tools:
# SentinelProducer: The "Mailman" that delivers messages to the rest of the system (Kafka).
# RawEvent: The standardized "Envelope" we put all raw data into.
from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils import collection_switches, open_waters
from shared.utils.ais_area_store import read_areas, save_areas
from shared.utils.ais_areas import AISSTREAM, OPEN_WATERS, AreaClocks, ShipFeed
from shared.utils.feed_clock import FeedClock
from shared.utils.heartbeat import read_feed_window, save_feed_window, start_heartbeat_task



from shared.utils.logging import setup_sentinel_logging
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.maritime_osint import AisFix, VesselStateTracker, vessel_state_key
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import swallowed

logger = setup_sentinel_logging("collector.ais", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

AISSTREAM_API_KEY = os.getenv("AISSTREAM_API_KEY")


def ship_feed() -> ShipFeed:
    """Which source this process reads."""
    return OPEN_WATERS if collection_switches.on(collection_switches.OPEN_WATERS_AIS) else AISSTREAM


def require_api_key() -> None:
    """Stops the service when it has no key. Called at start, not at import: exiting while being loaded took down anything that
    only wanted the zone table, five tests among them, on every host without a key (23 Dec 2026)."""
    if ship_feed() is AISSTREAM and not AISSTREAM_API_KEY:
        logger.error("AISSTREAM_API_KEY is not set in environment variables.")
        sys.exit(1)


# The WebSocket endpoint provided by AISStream.io
AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"

from shared.utils.maritime_behaviour import AIS_COVERAGE_BOXES, AIS_COVERAGE_NAMES  # noqa: E402

# GEOGRAPHIC FILTERS (Bounding Boxes)
# Format: [[min_lat, min_lon], [max_lat, max_lon]]
# High-interest global maritime chokepoints and economic zones.
# Named so that a zone delivering nothing can be reported by name rather than
# being silently absent from the output. See ZONE_COVERAGE_WINDOW_SEC below.
ZONE_NAMES = list(AIS_COVERAGE_NAMES)

# The boxes live in shared/utils/maritime_behaviour.py, with the reasoning
# for each, because the dark-vessel detector needs the same edges: a hull
# that sails out of a box is not a hull that switched its transponder off.
WATCH_ZONES = AIS_COVERAGE_BOXES
 
# What to ask AISStream for.
#
# This was ["PositionReport", "ShipStaticData"] -- Class A only. AISStream
# serves 25 types, and measured over one 3-minute window on the Taiwan box with
# no filter at all: 261 messages arrived, of which this list admitted 101.
# The 160 discarded were Class B:
#
#   StandardClassBPositionReport   89   position, speed, course, no nav status
#   ExtendedClassBPositionReport   47   the same plus name and ship type
#   StaticDataReport               24   Class B identity, no position
#
# Class B is what fishing boats, tugs, tenders, pilot craft and small coastal
# traffic carry. In a chokepoint that is not the background -- it is most of
# the movement, and small craft massing near a strait is the kind of thing this
# platform exists to notice. 61.3% of the feed was being dropped at the
# subscription for no stated reason.
#
# StaticDataReport is admitted for the same reason ShipStaticData is: it names
# the vessel, and a position without a name is a contact rather than a ship.
MESSAGE_TYPES = [
    "PositionReport",
    "ShipStaticData",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
    "StaticDataReport",
]

# ── TIMESTAMP PARSER ──────────────────────────────────────────────────────────

def _parse_aisstream_time(time_utc_str: str) -> datetime:
    """
    Parse AISstream time_utc field to a tz-aware datetime.
 
    AISstream format is one of:
      "2024-03-15 08:42:00.123 +0000 UTC"   ← milliseconds (3 digits)
      "2024-03-15 08:42:00.123456 +0000 UTC" ← microseconds (6 digits)
      "2024-03-15 08:42:00 +0000 UTC"        ← no fractional seconds
 
    FIX: Previously only %H:%M:%S.%f was tried. %f in strptime accepts
    1–6 digits, so milliseconds (3 digits) actually WOULD parse correctly —
    BUT only if the string is split correctly first. The real failure case
    was malformed strings where split(" +") fails. Now we try three formats
    in order and fall back to now() only if all fail.
    """
    # 1. Fallback: If the field is missing/empty, use current time.
    if not time_utc_str:
        return datetime.now(timezone.utc)
    
    # STRIP TIMEZONE SUFFIX
    # The API returns " +0000 UTC" at the end, which Python's strptime doesn't like.
    # We split by " +" and keep the left part (the clean date string).
    dt_part = time_utc_str.split(" +")[0].strip()

    # 2. Try formats: First with fractional seconds (microseconds), then without.
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            # .replace(tzinfo=timezone.utc) forces the object to be "aware" of UTC.
            # Without this, Python assumes local system time, which causes bugs across timezones.
            return datetime.strptime(dt_part, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue

    logger.debug(f"Failed to parse AISstream time_utc: {time_utc_str}")
    return datetime.now(timezone.utc)

# ── SUBSCRIPTION ──────────────────────────────────────────────────────────────

def build_subscription() -> dict:
    """
    Constructs the JSON message sent to AISStream to authenticate and set filters.
    This tells the server: "I am User X, please send me Position Reports for these Regions."
    """
    return {
        "APIKey": AISSTREAM_API_KEY,
        "BoundingBoxes": WATCH_ZONES,
        "FilterMessageTypes": MESSAGE_TYPES,
    }

# ── COUNTER ───────────────────────────────────────────────────────────────────

class MessageCounter:
    """
    Performance Monitor.
    Tracks messages per second (MPS) so we can see if the stream is healthy.
    If MPS drops to 0, we know something is wrong upstream.
    """
    def __init__(self, feed: ShipFeed = AISSTREAM):
        self.feed      = feed
        self.total     = 0
        self.per_type  = {}
        self.per_zone  = {}
        self._start    = datetime.now(timezone.utc)

    def note_position(self, lat: float, lon: float) -> None:
        """Records which watch zone a report came from.

        Subscribing to a box is not the same as receiving from it. AISStream is
        a terrestrial aggregator fed by volunteer receivers, so coverage follows
        where those receivers are: dense across Europe and East Asia, absent in
        the Persian Gulf and West Africa. The Strait of Hormuz has been in this
        subscription throughout and has never delivered a single message --
        neither has Bab-el-Mandeb -- while Taiwan Strait returns thousands a day.
        A silently empty zone reads exactly like a quiet one.
        """
        name = self.feed.area_of(lat, lon)
        if name is not None:
            self.per_zone[name] = self.per_zone.get(name, 0) + 1
 
    def increment(self, msg_type: str):
        self.total += 1
        self.per_type[msg_type] = self.per_type.get(msg_type, 0) + 1
 
    def log_stats(self):
        elapsed = (datetime.now(timezone.utc) - self._start).total_seconds()
        rate    = self.total / elapsed if elapsed > 0 else 0
        detail  = " | ".join(f"{k}:{v}" for k, v in self.per_type.items())
        logger.info(f"AIS: {self.total} msgs @ {rate:.1f}/s — {detail}")

        # Which subscribed zones produced nothing this window. Reported rather
        # than left to inference: the system claims to watch nine chokepoints
        # and four of them have never returned a message.
        silent = [z for z in self.feed.areas if not self.per_zone.get(z)]
        if silent and self.total:
            logger.info(
                "AIS zone coverage: %s of %s zones delivering (%s). Silent: %s. "
                "A subscribed box with no receiver coverage looks identical to "
                "a quiet one.",
                len(self.feed.areas) - len(silent), len(self.feed.areas),
                ", ".join(f"{z}:{n}" for z, n in sorted(self.per_zone.items(), key=lambda kv: -kv[1])),
                ", ".join(silent),
            )

        self._start   = datetime.now(timezone.utc)
        self.total    = 0
        self.per_type = {}
        self.per_zone = {}

# ── COLLECTION LOOP ───────────────────────────────────────────────────────────



def _connect(feed: ShipFeed) -> Any:
    if feed is OPEN_WATERS:
        return websockets.connect(
            open_waters.URL, user_agent_header=open_waters.USER_AGENT, ping_interval=20, ping_timeout=30, open_timeout=45,
            max_size=10_000_000, ssl=ssl.create_default_context(),
        )
    return websockets.connect(
        AISSTREAM_URL,
        ping_interval=20,
        ping_timeout=30,
        open_timeout=45,
        max_size=10_000_000,
        ssl=ssl.create_default_context(),
    )


def warn_of_areas(areas: AreaClocks, now: float) -> None:
    """Says once when an area stops being heard, and once when it is back. The routine count above is no warning: the Taiwan Strait fell from
    thousands of messages an hour to none on 1 January 2027 and only that line showed it."""
    gone, back = areas.changes(now)
    if gone:
        logger.warning("No ship is heard in: %s. That is not an empty sea, and no dark ship can be told there.", ", ".join(gone))
    if back:
        logger.warning("Ships are heard again in: %s.", ", ".join(back))


async def collect(producer: SentinelProducer, counter: MessageCounter, clock: FeedClock, redis: Any, areas: Optional[AreaClocks] = None):
    areas = areas or AreaClocks(AISSTREAM, time.time())
    feed = areas.feed
    first_retry, longest_retry = (open_waters.FIRST_RETRY_SEC, open_waters.LONGEST_RETRY_SEC) if feed is OPEN_WATERS else (1, 15)
    # Whether a ship's own silence is judged against its area or the whole feed.
    by_area = feed.needs_area_check or collection_switches.on(collection_switches.AREA_SILENCE)
    backoff = first_retry
    tracker = VesselStateTracker()
    # Built here, not in a sibling function. metrics.ingested() sat in the hot
    # path referring to a name this scope never defined, and the NameError was
    # caught by the broad `except Exception` a few lines below -- so messages
    # still reached Kafka while every one of them took the failure path and no
    # ingest metric was ever recorded. for_service() hands main() the same
    # instance: two separate objects left the starvation watcher in main()
    # seeing zero arrivals forever, so collector_starved stayed 1 while 9,230
    # messages a week flowed.
    metrics = _collector_metrics("collector-ais")

    while True:
        try:
            logger.info(f"Connecting to {feed.label}...")

            async with _connect(feed) as ws:
                await ws.send(open_waters.subscription() if feed is OPEN_WATERS else json.dumps(build_subscription()))
                logger.info(f"Subscribed — {len(feed.areas)} zones, types: {MESSAGE_TYPES}")
                if feed is AISSTREAM:
                    backoff = first_retry  # Reset backoff after successful connection

                last_stats = asyncio.get_event_loop().time()

                async for raw_msg in ws:
                    try:
                        data = json.loads(raw_msg)
                        if feed is OPEN_WATERS:
                            data = open_waters.as_aisstream(data, MESSAGE_TYPES)
                            if data is None:
                                continue
                            backoff = first_retry      # only a ship proves it works: a refusal comes after a good connection
                        msg_type = data.get("MessageType", "Unknown")
                        counter.increment(msg_type)

                        # The handshake is not an observation.
                        #
                        # Every connection produced one SubscriptionConfirmation
                        # onto the maritime topic, where the enricher has no
                        # branch for it and counted it as dropped input. It is
                        # one message per reconnect, which is exactly the volume
                        # at which a real unrouted feed would be indistinguishable
                        # from it.
                        if msg_type == "SubscriptionConfirmation":
                            logger.info(
                                "Subscription confirmed (compression=%s).",
                                (data.get("Message") or {}).get("CompressionEnabled"),
                            )
                            continue
                        meta = data.get("MetaData", {})
                        mmsi = str(meta.get("MMSI", "unknown"))
                        msg_body = (data.get("Message") or {}).get(msg_type) or {}
                        imo = msg_body.get("ImoNumber") or meta.get("IMO")
                        vkey = vessel_state_key(imo=imo, mmsi=mmsi) or mmsi
                        occurred_at = _parse_aisstream_time(meta.get("time_utc", ""))
                        def _clean_nmea(val: Any, *, max_exclusive: float, min_inclusive: float = 0.0, positive_only: bool = False) -> Optional[float]:
                            if val is None:
                                return None
                            try:
                                fv = float(val)
                            except (TypeError, ValueError):
                                return None
                            if not math.isfinite(fv):
                                return None
                            if positive_only and fv <= 0.0:
                                return None
                            if fv < min_inclusive or fv >= max_exclusive:
                                return None
                            return fv

                        try:
                            lat_v = float(meta.get("latitude"))
                            lon_v = float(meta.get("longitude"))
                            if not (
                                math.isfinite(lat_v)
                                and math.isfinite(lon_v)
                                and -90.0 <= lat_v <= 90.0
                                and -180.0 <= lon_v <= 180.0
                            ):
                                raise ValueError(f"AIS sentinel/out-of-range coords: ({lat_v}, {lon_v})")
                        except (TypeError, ValueError) as _exc:
                            swallowed("collector_ais.collect", _exc)
                            metrics.rejected("invalid_coords")
                            continue

                        counter.note_position(lat_v, lon_v)
                        heard_at = time.time()
                        delivering_since = clock.since(heard_at)
                        if by_area:
                            delivering_since = max(delivering_since, areas.since(lat_v, lon_v, heard_at))
                        osint_res = tracker.ingest_fix(AisFix(
                            vessel_key=vkey,
                            mmsi=mmsi,
                            lat=lat_v,
                            lon=lon_v,
                            ts=occurred_at.timestamp(),
                            sog_kts=_clean_nmea(msg_body.get("Sog"), max_exclusive=102.3),
                            cog_deg=_clean_nmea(msg_body.get("Cog"), max_exclusive=360.0),
                            heading_deg=_clean_nmea(msg_body.get("TrueHeading"), max_exclusive=360.0),
                            draft_m=_clean_nmea(msg_body.get("MaximumStaticDraught"), max_exclusive=100.0, positive_only=True),
                            imo=str(imo) if imo else None,
                            name=meta.get("ShipName") or msg_body.get("Name"),
                        ), delivering_since=delivering_since)
                        vkey = osint_res["vessel_key"]
                        if (
                            osint_res["spoof_alerts"]
                            or osint_res["dark_gap_draft"]
                            or osint_res["flag_hopped"]
                            or osint_res["name_changed"]
                        ):
                            data["maritime_osint"] = {
                                "vessel_key": vkey,
                                "spoof_alerts": [a.__dict__ for a in osint_res["spoof_alerts"]],
                                "dark_gap_draft": osint_res["dark_gap_draft"].__dict__ if osint_res["dark_gap_draft"] else None,
                                "flag_hopped": osint_res["flag_hopped"],
                                "name_changed": osint_res["name_changed"],
                            }
                        event = RawEvent(
                            source=feed.key,
                            occurred_at=occurred_at,
                            raw_payload=data,
                        )
                        await producer.send(Topics.RAW_MARITIME, event.model_dump(mode="json"), key=vkey)
                        metrics.ingested()
                        # Counted once it is published: a message that never reached Kafka is silence to everything downstream.
                        arrived = time.time()
                        if clock.message(arrived) and clock.window and await save_feed_window(redis, "collector-ais", clock.window):
                            clock.saved(arrived)
                        if areas.message(lat_v, lon_v, mmsi, arrived, open_waters.heard_by(data)):
                            await save_areas(redis, areas, arrived)
                    except open_waters.Refused:
                        raise
                    except json.JSONDecodeError as e:
                        metrics.rejected("json_decode")
                        logger.error(f"Failed to decode AIS message: {e}")
                    except Exception as e:
                        logger.error(f"Error processing AIS message: {e}", exc_info=True)

                    now = asyncio.get_event_loop().time()
                    if now - last_stats > 30:
                        counter.log_stats()
                        warn_of_areas(areas, time.time())
                        last_stats = now
        except asyncio.CancelledError:
            logger.info("AIS collector task cancelled. Exiting loop...")
            raise
        except open_waters.Refused as e:
            metrics.upstream_error("openwaters_refused")
            logger.error(f"Open Waters refused the subscription: {e} — trying again in {backoff}s")
        except websockets.exceptions.InvalidStatusCode as e:
            logger.warning(f"{feed.label} upstream server temporary HTTP {e.status_code} status — reconnecting in {backoff}s...")
        except websockets.exceptions.ConnectionClosed as e:
            logger.warning(f"WebSocket closed: {e} — reconnecting in {backoff}s")
        except websockets.exceptions.WebSocketException as e:
            logger.error(f"WebSocket error: {e} — reconnecting in {backoff}s")
        except Exception as e:
            logger.error(f"Unexpected error ({type(e).__name__}): {repr(e)} — reconnecting in {backoff}s")

        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, longest_retry)

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL AIS Collector..")
    feed = ship_feed()
    logger.info(f"Source: {feed.label}  |  Zones: {len(feed.areas)}  |  Kafka: {os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')}")
    producer = SentinelProducer(service_name="collector-ais")
    await producer.start()
    counter = MessageCounter(feed)
    hb_task = None
    try:
        redis = await get_redis()
        # Throughput counters. The heartbeat proves this process is alive;
        # these prove it is still producing.
        metrics = _collector_metrics("collector-ais")
        await metrics.start(redis)
        # AISStream accepts an inactive API key without ever returning an error:
        # the socket opens, the subscription is acknowledged, and no message ever
        # arrives. Nothing in the connect path can detect that, so the absence
        # of data is what has to be watched.
        safe_create_task(metrics.watch_for_starvation(source=feed.key))
        # Kept across restarts, so a restart during an outage neither hides the outage nor ends it.
        clock = FeedClock(time.time(), await read_feed_window(redis, "collector-ais"))
        try:
            stored = await read_areas(redis)
        except Exception as exc:
            swallowed("collector_ais.read_areas", exc, logger)
            stored = None
        areas = AreaClocks(feed, time.time(), stored)
        await save_areas(redis, areas, time.time())      # so an area that never delivers is on record from the start
        hb_task = safe_create_task(start_heartbeat_task(
            redis, "collector-ais", metadata=lambda: {"feed_silent_seconds": round(clock.silent_for(time.time()))},
        ))
        await collect(producer, counter, clock, redis, areas)
    except KeyboardInterrupt:
        logger.info("Shutting down AIS Collector...")
    finally:
        if hb_task: hb_task.cancel()
        await producer.close()

if __name__ == "__main__":
    from shared.utils.shutdown import run_service
    require_api_key()
    run_service(main())

