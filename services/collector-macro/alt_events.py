"""
services/collector-macro/alt_events.py

Publishes the notable alternative-data readings (shared/utils/altdata_events.py) once each, as finished events that enrichment stores unchanged.
No model is called for them anywhere: see CONTEXT_ONLY_TYPES.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, List

from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import altdata_events as ae
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.macro.alt_events")

INTERVAL_SEC = 3600
SENT_KEY = "sentinel:altdata:events_sent"
SENT_TTL_SEC = 90 * 86400

_CHOKEPOINTS = """
    SELECT DISTINCT ON (entity_id, obs_date) entity_id, name, obs_date, n_total FROM portwatch_daily
    WHERE kind = 'chokepoint' AND obs_date >= $1 ORDER BY entity_id, obs_date, first_seen_at DESC
"""
_RETAIL = """
    SELECT release_period, naics, label, period, sales, sales_year_ago, published_at FROM census_retail_releases
    WHERE release_period = (SELECT max(release_period) FROM census_retail_releases)
"""
_PRESSURE = "SELECT vintage, month, value FROM gscpi_vintages WHERE vintage = (SELECT max(vintage) FROM gscpi_vintages) ORDER BY month DESC LIMIT 2"
_ATTENTION = """
    SELECT ticker, value, day FROM stock_features_daily WHERE feature = 'alt_wiki_attention'
      AND day = (SELECT max(day) FROM stock_features_daily WHERE feature = 'alt_wiki_attention')
"""


async def candidates(db: Any, today: date) -> List[Any]:
    out = ae.chokepoint_events(await db.query(_CHOKEPOINTS, today - timedelta(days=440)) or [], today)
    out += ae.retail_events(await db.query(_RETAIL) or [], today)
    out += ae.pressure_events(await db.query(_PRESSURE) or [], today)
    out += ae.attention_events(await db.query(_ATTENTION) or [], today)
    return out


async def publish_new(db: Any, redis: Any, producer: Any, today: date) -> int:
    """Each reading once. It is marked sent only after the send succeeded, so a failed send is tried again."""
    raw = getattr(redis, "raw", redis)
    sent = 0
    for event in await candidates(db, today):
        if await raw.sismember(SENT_KEY, event.event_id):
            continue
        # Typed on the raw message too: agents read this topic, and the type is what makes them drop it.
        message = RawEvent(event_id=event.event_id, source=ae.SOURCE, type=event.type.value, occurred_at=event.occurred_at,
                           raw_payload={"normalized_event": event.model_dump(mode="json")})
        await producer.send(Topics.RAW_TRADFI, message.model_dump(mode="json"), key=event.primary_entity.id)
        await raw.sadd(SENT_KEY, event.event_id)
        await raw.expire(SENT_KEY, SENT_TTL_SEC)
        sent += 1
    return sent


async def run_forever() -> None:
    from shared.db import get_redis, get_timescale
    from shared.kafka import SentinelProducer

    await asyncio.sleep(600)
    producer = SentinelProducer(service_name="collector-macro-altdata")
    await producer.start()
    try:
        while True:
            try:
                n = await publish_new(await get_timescale(), await get_redis(), producer, datetime.now(timezone.utc).date())
                if n:
                    logger.info("Alternative data: %s new readings published as context events", n)
            except Exception as e:
                swallowed("collector_macro.alt_events", e, logger)
            await asyncio.sleep(INTERVAL_SEC)
    finally:
        await producer.close()


__all__ = ["candidates", "publish_new", "run_forever"]
