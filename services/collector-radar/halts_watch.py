"""
services/collector-radar/halts_watch.py

Nasdaq Trader's trading-halt feed (shared/utils/halts.py, C5): news-pending, volatility (LULD) and market-wide halts on every US
listing, each published once as a finished event.

Built switched OFF: HALTS_FEED defaults to 0. The feed's terms (reviewed 16 Dec 2026) forbid editing or misrepresenting the data
and are governed by New York law; accepting them is the owner's call, so the owner turns this on.
"""
from __future__ import annotations

import asyncio
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import aiohttp

from shared.kafka import Topics
from shared.models import NormalizedEvent, RawEvent
from shared.models.events import Entity, EntityType, EventType
from shared.utils import halts
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.radar.halts")


def halt_event(row: dict, key: str) -> NormalizedEvent:
    """The finished event for one halt row, with an id fixed by the halt so a resend is the same event."""
    d = halts.describe(row)
    symbol = str(row.get("IssueSymbol", "")).upper()
    return NormalizedEvent(
        event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, key)),
        type=EventType.MARKET_ANOMALY,
        occurred_at=halts.halted_at(row) or datetime.now(timezone.utc),
        source=halts.SOURCE,
        source_reliability=0.99,
        primary_entity=Entity(id=symbol, type=EntityType.INSTRUMENT, name=row.get("IssueName") or symbol),
        headline=str(d["headline"]),
        tags=list(d["tags"]),
        anomaly_score=float(d["score"]),
        region="US",
        country_code="US",
    )


async def poll_once(session: aiohttp.ClientSession, producer: Any, raw: Any) -> int:
    """New halts published; returns how many."""
    async with session.get(halts.FEED_URL, timeout=aiohttp.ClientTimeout(total=20)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"halt feed HTTP {resp.status}")
        text = await resp.text()
    sent = 0
    for row in halts.parse(text):
        symbol = str(row.get("IssueSymbol", "")).upper()
        if not symbol:
            continue
        key = halts.SENT_KEY.format(symbol=symbol, date=row.get("HaltDate", ""), time=row.get("HaltTime", ""),
                                    code=row.get("ReasonCode", ""))
        if await raw.exists(key):
            continue
        event = halt_event(row, key)
        message = RawEvent(event_id=event.event_id, source=halts.SOURCE, type=event.type.value, occurred_at=event.occurred_at,
                           raw_payload={"normalized_event": event.model_dump(mode="json")})
        await producer.send(Topics.RAW_TRADFI, message.model_dump(mode="json"), key=symbol)
        await raw.set(key, "1", ex=halts.SENT_TTL_SEC)
        sent += 1
        logger.info("Halt: %s", event.headline)
    return sent


async def run(session: aiohttp.ClientSession, producer: Any, redis_client: Any) -> None:
    """Every minute while HALTS_FEED=1; returns at once otherwise."""
    if os.getenv("HALTS_FEED", "0") != "1":
        logger.info("Trading-halt feed is off (HALTS_FEED=0); it waits for the owner's decision on the feed's terms.")
        return
    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            await poll_once(session, producer, raw)
        except Exception as exc:
            swallowed("collector_radar.halts", exc, logger)
        await asyncio.sleep(halts.POLL_SEC)


__all__ = ["halt_event", "poll_once", "run"]
