"""
services/collector-macro/treasury_auctions.py

US Treasury auction results (bid-to-cover, high yield, bidder shares) into `treasury_auctions`, every auction since 2016, with a release time
recorded. TreasuryDirect web service, no key. Measurement only: nothing here feeds an alert, a Kafka topic or the recommendation engine; the event
study is scripts/study_treasury_auctions.py. The tail against the when-issued yield is not in this feed and is not stored.

From 16 Dec 2026 (C3) a note, bond or TIPS auction whose demand sits 1.5 standard deviations from the same security's last six
is also published once as a finished event (shared/utils/auction_events.py), so a weak 10-year sale can meet the moves after it.
Off with AUCTION_EVENTS=0.
"""
from __future__ import annotations

import asyncio
import logging
import os
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from shared.kafka import Topics
from shared.models import NormalizedEvent, RawEvent
from shared.models.events import Entity, EntityType, EventType
from shared.utils import auction_events as ae
from shared.utils.auction_parse import COLUMNS, SEARCH_URL, parse_records
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.macro.treasury_auctions")

FIRST_DAY = date(2016, 1, 1)
REQUEST_PAUSE_SEC = 1.0
TOPUP_INTERVAL_SEC = 3 * 3600
# The search filters on issue date, which trails the auction by days; the window reaches ahead of today so an auction that closed this morning is in it.
LOOKBACK_DAYS = 45
LOOKAHEAD_DAYS = 14

INSERT_SQL = f"""
    INSERT INTO treasury_auctions ({", ".join(COLUMNS)})
    VALUES ({", ".join(f"${i + 1}" for i in range(len(COLUMNS)))})
    ON CONFLICT (cusip, auction_date) DO NOTHING
"""


def month_windows(start: date, end: date) -> List[tuple]:
    """Consecutive (first day, last day) month windows covering start..end; one request each stays under the service's row cap."""
    out = []
    d = date(start.year, start.month, 1)
    while d <= end:
        nxt = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
        out.append((d, nxt - timedelta(days=1)))
        d = nxt
    return out


async def fetch_window(session: Any, start: date, end: date) -> List[Dict[str, Any]]:
    params = {"format": "json", "startDate": start.isoformat(), "endDate": end.isoformat()}
    async with session.get(SEARCH_URL, params=params) as resp:
        if resp.status != 200:
            raise RuntimeError(f"TreasuryDirect HTTP {resp.status}")
        data = await resp.json(content_type=None)
    return data if isinstance(data, list) else []


async def sync(session: Any, db: Any, today: Optional[date] = None) -> int:
    """First run: every month since 2016. After that: the last 45 days and the next two weeks. Returns rows read."""
    today = today or date.today()
    last = await db.query("SELECT MAX(auction_date) AS d FROM treasury_auctions")
    have = last[0]["d"] if last and last[0]["d"] else None
    start = FIRST_DAY if have is None else today - timedelta(days=LOOKBACK_DAYS)
    windows = month_windows(start, today + timedelta(days=LOOKAHEAD_DAYS)) if have is None else [(start, today + timedelta(days=LOOKAHEAD_DAYS))]
    read = 0
    for a, b in windows:
        rows = parse_records(await fetch_window(session, a, b))
        if rows:
            await db.execute_many(INSERT_SQL, rows)
        read += len(rows)
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    return read


_RECENT_SQL = """
    SELECT cusip, auction_date, security_type, security_term, bid_to_cover, high_yield, dealer_share, cash_management, published_at
    FROM treasury_auctions WHERE auction_date >= $1 AND bid_to_cover IS NOT NULL ORDER BY auction_date
"""
_HISTORY_SQL = """
    SELECT cusip, auction_date, security_type, security_term, bid_to_cover, dealer_share, cash_management
    FROM treasury_auctions WHERE security_type = $1 AND security_term = $2 AND auction_date < $3 AND bid_to_cover IS NOT NULL
      AND NOT coalesce(cash_management, false)
    ORDER BY auction_date DESC LIMIT $4
"""
ANNOUNCE_DAYS = 3
SENT_TTL_SEC = 14 * 86400


def auction_event(row: Dict[str, Any], s: Dict[str, Any]) -> NormalizedEvent:
    """The finished event for one auction surprise, with an id fixed by the auction so a resend is the same event."""
    d = ae.describe(row, s)
    term = str(row.get("security_term") or "").strip()
    at = row.get("published_at")
    if not isinstance(at, datetime):
        at = datetime.now(timezone.utc)
    return NormalizedEvent(
        event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"treasury-auction:{row.get('cusip')}:{row.get('auction_date')}")),
        type=EventType.MACRO_RELEASE,
        occurred_at=at,
        source=ae.SOURCE,
        source_reliability=0.98,
        primary_entity=Entity(id=f"MACRO:UST_{term.upper().replace('-', '_').replace(' ', '_')}", type=EntityType.INSTRUMENT,
                              name=f"{term} Treasury {str(row.get('security_type') or '').strip()} auction"),
        headline=d["headline"],
        region="US",
        country_code="US",
        anomaly_score=ae.anomaly(float(s["demand_z"])),
        tags=d["tags"] + ["no_consensus"],
    )


async def announce(db: Any, redis: Any, producer: Any, today: Optional[date] = None) -> int:
    """Each unusual recent coupon auction once. Marked sent only after the send succeeds."""
    today = today or date.today()
    raw = getattr(redis, "raw", redis)
    sent = 0
    for row in await db.query(_RECENT_SQL, today - timedelta(days=ANNOUNCE_DAYS)) or []:
        row = dict(row)
        if not ae.is_coupon(row):
            continue
        history = [dict(h) for h in await db.query(_HISTORY_SQL, row["security_type"], row["security_term"], row["auction_date"],
                                                     ae.HISTORY) or []]
        s = ae.surprise(row, history)
        if s is None:
            continue
        key = ae.SENT_KEY.format(cusip=row["cusip"], day=row["auction_date"])
        if await raw.exists(key):
            continue
        event = auction_event(row, s)
        message = RawEvent(event_id=event.event_id, source=ae.SOURCE, type=event.type.value, occurred_at=event.occurred_at,
                           raw_payload={"normalized_event": event.model_dump(mode="json")})
        await producer.send(Topics.RAW_TRADFI, message.model_dump(mode="json"), key=event.primary_entity.id)
        await raw.set(key, "1", ex=SENT_TTL_SEC)
        sent += 1
        logger.info("Treasury auction event: %s", event.headline)
    return sent


async def run_forever() -> None:
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    await asyncio.sleep(210)
    timeout = aiohttp.ClientTimeout(total=120)
    failures = 0
    producer = None
    if os.getenv("AUCTION_EVENTS", "1") == "1":
        from shared.kafka import SentinelProducer
        producer = SentinelProducer(service_name="collector-macro-auctions")
        await producer.start()
    while True:
        try:
            async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": "Sentinel-Intelligence-Platform/1.0"}) as session:
                db = await get_timescale()
                before = await db.query("SELECT COUNT(*) AS n FROM treasury_auctions")
                read = await sync(session, db)
                after = await db.query("SELECT COUNT(*) AS n FROM treasury_auctions")
                added = int(after[0]["n"]) - int(before[0]["n"])
                if added:
                    logger.info("Treasury auctions: %s new rows (%s read)", added, read)
            failures = 0
            if producer is not None:
                try:
                    from shared.db import get_redis
                    await announce(db, await get_redis(), producer)
                except Exception as e:
                    swallowed("collector_macro.treasury_auctions.announce", e, logger)
        except Exception as e:
            failures += 1
            swallowed("collector_macro.treasury_auctions", e, logger)
        await asyncio.sleep(next_delay(failures, TOPUP_INTERVAL_SEC))


__all__ = ["announce", "auction_event", "fetch_window", "month_windows", "run_forever", "sync"]
