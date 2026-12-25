"""
services/enrichment/gap_detector.py
 
Runs as an asyncio background task inside the enrichment service.
Every 15 minutes, scans Redis for vessels last seen in watch zones.
If silence exceeds the region threshold → emits a VESSEL_DARK event.
 
FIX (code review): Redis KEYS command replaced with SCAN.
  redis.keys("vessel:last_seen:*") is O(N) across all Redis keys and blocks
  the Redis server for the entire scan duration. With thousands of tracked
  vessels and other keys this causes latency spikes every 15 minutes.
  scan_iter() iterates in small batches (default 10 keys per round-trip)
  and yields keys lazily without blocking Redis.
"""
import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import List, Optional
 
from shared.kafka import Topics
from shared.models import NormalizedEvent, EventType, Entity, EntityType, VesselData
from shared.utils import collection_switches
from shared.utils.feed_clock import FeedWindow
from shared.utils.heartbeat import clear_scan_suppression, is_component_healthy, read_feed_window, record_scan_suppression
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.port_zones import moored_in_port
from shared.utils.maritime_behaviour import could_have_left_coverage
from shared.utils.ais_area_store import read_areas
from shared.utils.ais_areas import AreaRecord
from shared.utils.osint_bridges import vessel_exposure_tags
from shared.utils.subject_tagging import tag_event

logger = logging.getLogger("enrichment.gap_detector")
 
# How long an already-reported dark vessel stays reported.
#
# Long enough to survive a deploy -- which is the failure this replaces -- and
# short enough that a vessel dark for a fortnight is eventually raised again.
SEEN_GAP_TTL_SEC = 7 * 86400

# The waits before and after a scan. The record of a suppressed scan has to outlast them (SCAN_SUPPRESSION_TTL_SEC).
SCAN_WAITS_SEC = (900, 300)

# Set while an outage of the ship feed has already been reported.
OUTAGE_REPORTED_KEY = "sentinel:maritime:feed_outage_reported"

DARK_THRESHOLDS = {
    "Strait of Hormuz":    1,
    "Iranian Territorial": 1,
    "Bab-el-Mandeb":       1,
    "Suez Canal":          4,
    "Taiwan Strait":       4,
    "North Korean Waters": 4,
    "Persian Gulf":        6,
    "Black Sea":           6,
    "Ukrainian Waters":    6,
    "Red Sea":             8,
    "South China Sea":     2,
    "Default":             24,
}


def _silent_in_its_area(areas: AreaRecord, lat: float, lon: float, last_seen: float, threshold_hours: float) -> bool:
    """Whether the ship stayed silent for the whole threshold while other ships in its area were being heard."""
    area = areas.area_of(float(lat), float(lon))
    window = areas.areas[area].window if area else None
    return window is not None and last_seen >= window.delivering_since and window.last_message_at - last_seen >= threshold_hours * 3600


class VesselGapDetector:
    def __init__(self, producer, scorer, db_writer, redis_client):
        self.producer = producer
        self.scorer = scorer
        self.db_writer = db_writer
        self.redis = redis_client
        # Deduplication in Redis, not in this process.
        #
        # The aviation twin of this detector held the same set in memory, and
        # every restart emptied it: the next scan re-reported every aircraft
        # already dark as though it had just gone silent, producing 200 and 262
        # events in the two hours of a deploy against a steady rate of a few.
        # Those records are indistinguishable in the database from real ones.
        # This detector had the identical defect and the same exposure.
        self._seen_key = "sentinel:maritime:seen_gaps"
        self._across_area_outage = 0

    async def run(self):
        logger.info("Starting Vessel Gap Detector background task")
        while True:
            await asyncio.sleep(SCAN_WAITS_SEC[0])
            try:
                await self._check()
            except Exception as e:
                logger.error(f"Error in gap detector: {e}", exc_info=True)
            await asyncio.sleep(SCAN_WAITS_SEC[1])
    async def _check(self):
        now = datetime.now(timezone.utc)
        
        # The heartbeat says the collector runs; the feed window says ship messages reach it. A silent feed makes every tracked hull
        # look dark at once: 152 were raised on 23 December 2026 while the heartbeat was fresh.
        feed = await read_feed_window(self.redis, "collector-ais")
        if not await is_component_healthy(self.redis, "collector-ais"):
            await self._suppress(now, "heartbeat_stale", "collector heartbeat stale")
            return
        if feed is None:
            await self._suppress(now, "feed_silent", "no record of when ship messages last arrived")
            return
        if feed.is_silent(now.timestamp()):
            await self._suppress(now, "feed_silent", f"no ship message for {feed.silent_for(now.timestamp()) / 3600.0:.1f}h")
            return
        try:
            areas = await read_areas(self.redis)
        except Exception as exc:
            swallowed("enrichment.gap_detector.areas", exc, logger)
            await self._suppress(now, "feed_silent", "the record of when each area last delivered cannot be read")
            return
        by_area = collection_switches.on(collection_switches.AREA_SILENCE) or bool(areas and areas.needs_area_check)
        if by_area and areas is None:
            await self._suppress(now, "feed_silent", "no record of when each area last delivered")
            return
        await self._clear_outage_report()
        self._across_area_outage = 0

        fired = 0
        has_keys = False
        batch_events_to_write: List[NormalizedEvent] = []
        
        # 1. Gather keys in batches to prevent event loop starvation
        batch_size = 500
        current_keys = []
        
        # Pull larger chunks from Redis to reduce round-trips
        async for key in self.redis.raw.scan_iter("vessel:last_seen:*", count=1000):
            has_keys = True
            current_keys.append(key)
            
            if len(current_keys) >= batch_size:
                fired_in_batch, events = await self._process_batch(current_keys, now, feed, areas, by_area)
                fired += fired_in_batch
                batch_events_to_write.extend(events)
                current_keys = []
                
        # Process remainder
        if current_keys:
            fired_in_batch, events = await self._process_batch(current_keys, now, feed, areas, by_area)
            fired += fired_in_batch
            batch_events_to_write.extend(events)

        if batch_events_to_write:
            # Stored first. A failed write raises here, before any vessel is marked as alerted, so the next sweep raises it again.
            await self.db_writer.write_events_batch(batch_events_to_write)
            for event in batch_events_to_write:
                await self._mark_and_publish(event)

        if self._across_area_outage:
            logger.info("Gap detector: %d silent ships were last heard in an area that has itself been quiet since: %s.", self._across_area_outage,
                        "not reported" if by_area else "reported as dark, because AREA_SILENCE_CHECK is off")
        if fired:
            logger.info(f"Gap detector: {fired} VESSEL_DARK events safely emitted & persisted.")
        elif not has_keys:
            logger.info("Gap Detector: No vessels tracked in Redis, skipping check")
    
    async def _suppress(self, now: datetime, flag: str, reason: str) -> None:
        """Records that this scan did not run, and reports the outage once rather than on every pass."""
        logger.warning("Suppressing VESSEL_DARK scan: %s.", reason)
        # Recorded where /health/data can see it: a suppressed scan is not a quiet feed, and the count alone cannot say which.
        await record_scan_suppression(self.redis, "vessel_dark", "collector-ais", reason)
        try:
            if await self.redis.raw.get(OUTAGE_REPORTED_KEY):
                return
        except Exception as exc:
            swallowed("enrichment.gap_detector.outage_reported", exc, logger)
        event = NormalizedEvent(
            type=EventType.INFRASTRUCTURE_DEGRADED,
            occurred_at=now,
            source="gap_detector",
            primary_entity=Entity(id="collector-ais", name="collector-ais", type=EntityType.INFRASTRUCTURE, flags=[flag]),
            headline=f"AIS feed down ({reason}) — suppressing false VESSEL_DARK alerts",
            anomaly_score=0.85,
            region="Global",
        )
        if self.db_writer:
            await self.db_writer.write_events_batch([event])
        if self.producer:
            # alerts.outbound has no consumer; the correlation service reads ENRICHED_EVENTS.
            await self.producer.send(Topics.ENRICHED_EVENTS, event.model_dump(mode="json"))
        try:
            await self.redis.raw.set(OUTAGE_REPORTED_KEY, now.isoformat(), ex=SEEN_GAP_TTL_SEC)
        except Exception as exc:
            swallowed("enrichment.gap_detector.outage_reported", exc, logger)

    async def _clear_outage_report(self) -> None:
        """The feed is delivering, so its next outage is a new one."""
        await clear_scan_suppression(self.redis, "vessel_dark")
        try:
            await self.redis.raw.delete(OUTAGE_REPORTED_KEY)
        except Exception as exc:
            swallowed("enrichment.gap_detector.outage_reported", exc, logger)

    async def _mark_and_publish(self, event: NormalizedEvent) -> None:
        """Records that this vessel's gap has been raised, then publishes it. Called only once the event is stored.

        The mark is built from the stored region, not the display one: the event carries "unknown waters" where the scan looked up
        "None", and a mismatch would raise the same vessel again on every pass.
        """
        mmsi = event.primary_entity.id
        region = event.region if event.region != "unknown waters" else None
        try:
            await self.redis.raw.hset(self._seen_key, f"{mmsi}:{region}", datetime.now(timezone.utc).isoformat())
            await self.redis.raw.expire(self._seen_key, SEEN_GAP_TTL_SEC)
        except Exception as e:
            logger.debug(f"Could not record seen vessel gap {mmsi}: {e}")
        await self.producer.send(Topics.ENRICHED_EVENTS, event.model_dump(), key=mmsi)

    async def _process_batch(
        self, keys: List[str], now: datetime, feed: FeedWindow, areas: Optional[AreaRecord] = None, by_area: bool = False,
    ):
        fired = 0
        events_to_write = []
        
        # 2. Redis Pipeline: Fetch ALL last_seen payloads in 1 round trip
        pipe = self.redis.raw.pipeline()
        for k in keys:
            pipe.get(k)
        last_seen_results = await pipe.execute()
        
        anomalous_mmsis = []
        parsed_data = {}
        
        for key, raw_val in zip(keys, last_seen_results):
            if not raw_val: continue
            
            try:
                val = json.loads(raw_val) if isinstance(raw_val, (str, bytes)) else raw_val
                if not isinstance(val, dict): continue
                
                mmsi = key.replace("vessel:last_seen:", "")
                ts_str = val.get("ts", "")
                region = val.get("region")
                
                last_seen = datetime.fromisoformat(ts_str)
                if last_seen.tzinfo is None:
                    last_seen = last_seen.replace(tzinfo=timezone.utc)
                    
                # Silence counts only while the feed was delivering, so it ends at the last message from any ship.
                heard_until = min(now.timestamp(), feed.last_message_at)
                gap_hours = max(0.0, heard_until - last_seen.timestamp()) / 3600
                threshold = DARK_THRESHOLDS.get(region, DARK_THRESHOLDS["Default"])
                
                # 3. FIXED DEDUPLICATION LOGIC: Self-Healing
                dedup_key = f"{mmsi}:{region}"
                if gap_hours < threshold:
                    # Ship is active. Remove from seen_gaps if it was previously dark.
                    try:
                        await self.redis.raw.hdel(self._seen_key, dedup_key)
                    except Exception as _exc:
                        swallowed("enrichment.gap_detector._process_batch", _exc, logger)
                    continue
                    
                # Last heard before the feed broke off: what the hull did during the outage is unknown. Judged again once it reports.
                if last_seen.timestamp() < feed.delivering_since:
                    dropped("enrichment.gap_detector.silent_across_outage", "silence overlaps an outage of the feed", logger)
                    continue

                # Out of coverage is not dark. AIS is received only inside the
                # subscribed boxes, so a hull under way near an edge that falls
                # silent has most likely sailed out of them.
                if could_have_left_coverage(val.get("lat"), val.get("lon"), val.get("speed"), gap_hours, areas.boxes if areas else None):
                    continue

                # A hull tied up in a harbour is not dark. 66% of a week's dark events were last seen in 23 harbour cells.
                harbour = moored_in_port(val.get("lat"), val.get("lon"), val.get("speed"))
                if harbour:
                    dropped("enrichment.gap_detector.moored_in_port", "silent hull last seen stopped in a harbour", logger, variant=harbour)
                    continue

                try:
                    if await self.redis.raw.hexists(self._seen_key, dedup_key):
                        continue  # Ship is STILL dark; not a new alert.
                except Exception as _exc:
                    swallowed("enrichment.gap_detector._process_batch", _exc, logger)

                # The area went quiet, not the ship: its receivers may be down while the rest of the feed reports.
                if areas is not None and not _silent_in_its_area(areas, val["lat"], val["lon"], last_seen.timestamp(), threshold):
                    self._across_area_outage += 1
                    if by_area:
                        dropped("enrichment.gap_detector.silent_across_area_outage", "silence overlaps an outage of the ship's area", logger)
                        continue

                # Marked where the event is emitted, not here. Marking before
                # the decision suppresses alerts that were never raised.
                
                # Queue for enrichment
                anomalous_mmsis.append(mmsi)
                parsed_data[mmsi] = {"val": val, "gap": gap_hours, "region": region}
                
            except Exception as e:
                logger.debug(f"Failed parsing key {key}: {e}")

        if not anomalous_mmsis:
            return 0, []

        # 4. Redis Pipeline: Fetch ALL info payloads for anomalous ships in 1 round trip
        pipe = self.redis.raw.pipeline()
        for mmsi in anomalous_mmsis:
            pipe.get(f"vessel:info:{mmsi}")
        info_results = await pipe.execute()
        
        # 5. Process and Emit
        for mmsi, info_raw in zip(anomalous_mmsis, info_results):
            data = parsed_data[mmsi]
            val = data["val"]
            info = json.loads(info_raw) if info_raw else {}
            
            flags = info.get("flags", []) if isinstance(info, dict) else []
            vtype = info.get("vessel_type", "Unknown") if isinstance(info, dict) else "Unknown"
            
            score = await self.scorer.score_vessel_dark(
                mmsi, data["gap"], data["region"], flags, val.get("heading", 0)
            )
            gap_hrs = round(data.get("gap", 0.0), 1)
            reg = data.get("region") or "unknown waters"
            event = NormalizedEvent(
                type=EventType.VESSEL_DARK, 
                occurred_at=now, 
                source="gap_detector", 
                primary_entity=Entity(
                    id=mmsi, 
                    type=EntityType.VESSEL, 
                    name=info.get("name", f"MMSI:{mmsi}"),
                    flags=flags,
                ),
                latitude = val.get("lat"),
                longitude = val.get("lon"),
                region = reg,
                headline=(
                    f"{vtype or 'Vessel'} '{info.get('name', f'MMSI:{mmsi}')}' went dark in "
                    f"{reg} after {gap_hrs}h of AIS silence"
                    + (f" (flagged: {', '.join(flags)})" if flags else "")
                ),
                vessel_data = VesselData(
                    mmsi=mmsi, 
                    gap_hours = gap_hrs, 
                    last_seen_region = reg, 
                    heading=val.get("heading"), 
                    speed_knots=val.get("speed"),
                    vessel_type = vtype,
                ),
                tags = list(filter(None, [
                    "dark_vessel",
                    "ais_gap", 
                    reg.lower().replace(" ", "_") if reg else None,
                ])) + vessel_exposure_tags(reg, vtype),
                anomaly_score=score,
            )
            # Written here, not through the enrichment loop, so the zone and subject tags are added here too.
            tag_event(event, {})

            events_to_write.append(event)
            fired += 1

        return fired, events_to_write