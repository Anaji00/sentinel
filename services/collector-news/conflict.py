"""
services/collector-news/conflict.py

Live readings for the conflict zones in shared/utils/conflict_zones.py.

Two sources, both public and keyless, chosen because they see what AIS cannot:
terrestrial AIS is volunteer-fed and on this deployment delivered one Strait of
Hormuz event in thirty days, while the war there was in the news daily.

  GDELT files     every 15 minutes, the articles reporting conflict in each zone
                  in every language, and the English headlines that name it.
                  The count over a week is the baseline a zone's trend is
                  measured against. See shared/utils/gdelt_files.py.

  NGA MSI         the active US broadcast navigational warnings (HYDROPAC,
                  HYDROLANT, HYDROARC, NAVAREA IV and XII): live firing,
                  missile tests, mines and GNSS interference, with coordinates.
                  From its API, or its daily text lists while that is down.

Readings go to Redis under the keys conflict_zones declares; the gateway reads
them. A failed fetch keeps the previous reading rather than blanking it.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.conflict_zones import (
    FEED_STATUS_KEY, GDELT_COUNTS_KEY, LIVE_TTL_SEC, NAV_WARNINGS_KEY, ZONE_LIVE_KEY, ZONES,
    assess_status, classify_warning,
)
from shared.utils.feed_status import http_reason, next_status
from shared.utils.gdelt_files import (
    DAYS_KEPT, FileError, article_urls, event_urls, slot_key, slot_time, slots_due, zone_articles, zone_headlines, zone_volumes,
)
from shared.utils.nga_memos import MEMO_AREAS, NGA_MEMO_URL, MemoError, parse_memo
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.news.conflict")

NGA_WARNINGS_URL = "https://msi.nga.mil/api/publications/broadcast-warn?output=json&status=A"

# A pass every quarter hour, as GDELT publishes. The first one also fetches the
# week before, one file at a time with a pause between quarter hours.
GDELT_CYCLE_SEC = 15 * 60
GDELT_PAUSE_SEC = 1.0
# Stored readings are brought up to date this often within a long first pass.
SLOTS_PER_UPDATE = 96
# A quarter hour whose files are still not there after this long is given up.
SLOT_GIVE_UP = timedelta(hours=6)
# Article lists are forty times the size of the event files: only recent ones.
HEADLINES_BACK = timedelta(hours=6)
# The last count read may lag this much before the feed counts as failing.
GDELT_STALE = timedelta(hours=3)
NAV_CYCLE_SEC = 60 * 60
HEADLINES_PER_ZONE = 20
USER_AGENT = "SENTINEL Intelligence Platform/1.0"

# Each source's status, for the gateway and the heartbeat (shared/utils/feed_status.py).
FEED_STATUS: Dict[str, Dict[str, Any]] = {}


class FeedError(Exception):
    """The upstream did not give a usable answer; the text says why."""


class NotThere(FeedError):
    """The upstream answered 404: this file is not published, or not yet."""


async def _get_bytes(session: aiohttp.ClientSession, url: str) -> bytes:
    """GET a page, or raise FeedError with the reason."""
    try:
        async with session.get(
            url, timeout=aiohttp.ClientTimeout(total=45), headers={"User-Agent": USER_AGENT},
        ) as resp:
            body = await resp.read()
            if resp.status == 404:
                raise NotThere("HTTP 404")
            if resp.status != 200:
                raise FeedError(http_reason(resp.status, body.decode("utf-8", errors="ignore")))
            return body
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        raise FeedError(f"request failed: {type(exc).__name__}") from exc


async def _get_text(session: aiohttp.ClientSession, url: str) -> str:
    return (await _get_bytes(session, url)).decode("utf-8", errors="ignore")


async def _get_json(session: aiohttp.ClientSession, url: str) -> Dict[str, Any]:
    """GET and decode a JSON object."""
    text = await _get_text(session, url)
    try:
        payload = json.loads(text, strict=False)
    except ValueError as exc:
        raise FeedError(f"not JSON: {' '.join(text.split())[:120]!r}") from exc
    if not isinstance(payload, dict):
        raise FeedError("the answer is not a JSON object")
    return payload


async def _record(redis_client: Any, feed: str, error: Optional[str]) -> None:
    """Note whether a source answered, here and where the gateway reads it."""
    FEED_STATUS[feed] = next_status(FEED_STATUS.get(feed), datetime.now(timezone.utc), error=error)
    try:
        await getattr(redis_client, "raw", redis_client).set(FEED_STATUS_KEY, json.dumps(FEED_STATUS), ex=LIVE_TTL_SEC)
    except Exception as exc:
        swallowed("collector.news.conflict.feed_status", exc, logger, detail=feed)


async def _stored(redis_client: Any, key: str) -> Dict[str, Any]:
    """A stored JSON object, or {} when there is none."""
    try:
        blob = await getattr(redis_client, "raw", redis_client).get(key)
        value = json.loads(blob) if blob else {}
        return value if isinstance(value, dict) else {}
    except Exception as exc:
        swallowed("collector.news.conflict.previous", exc, logger, detail=key)
        return {}


Counts = Dict[datetime, Optional[Dict[str, int]]]      # quarter hour to articles per zone; None for one given up


async def _stored_counts(redis_client: Any) -> Counts:
    rows = await getattr(redis_client, "raw", redis_client).hgetall(GDELT_COUNTS_KEY) or {}
    return {slot_time(k.decode() if isinstance(k, bytes) else k): json.loads(v) for k, v in rows.items()}


async def _read_slot(session: aiohttp.ClientSession, slot: datetime) -> Dict[str, int]:
    """Distinct articles per zone in one quarter hour. Both files or nothing: half of them would read as a quiet quarter hour."""
    articles: Dict[str, set] = {}
    for url in event_urls(slot):
        for zone_id, found in (await asyncio.to_thread(zone_articles, await _get_bytes(session, url))).items():
            articles.setdefault(zone_id, set()).update(found)
    return {zone_id: len(found) for zone_id, found in articles.items()}


async def _read_headlines(session: aiohttp.ClientSession, slot: datetime, into: Dict[str, List[Dict[str, Any]]]) -> None:
    for url in article_urls(slot):
        try:
            blob: Optional[bytes] = await _get_bytes(session, url)
        except NotThere:
            blob = None                              # usual: the list is not always split in two
        for zone_id, rows in (await asyncio.to_thread(zone_headlines, blob, slot) if blob else {}).items():
            into.setdefault(zone_id, []).extend(rows)


async def _store_zones(redis_client: Any, counts: Counts, headlines: Dict[str, List[Dict[str, Any]]]) -> None:
    """Every zone's reading, from the counts so far and the headlines just read joined to those stored."""
    now = datetime.now(timezone.utc)
    read = {slot: c for slot, c in counts.items() if c is not None}
    oldest = (now - timedelta(days=1)).strftime("%Y%m%dT%H%M%SZ")
    for zone in ZONES:
        key = ZONE_LIVE_KEY.format(zone_id=zone.zone_id)
        stored = await _stored(redis_client, key)
        articles = {a["url"]: a for a in (stored.get("articles") or []) + headlines.get(zone.zone_id, []) if str(a.get("seendate")) >= oldest}
        volumes = zone_volumes(read, zone.zone_id)
        reading = {
            **volumes,
            **assess_status(zone.prior, volumes["volume_24h"] or 0.0, volumes["baseline_daily"] if volumes["volume_24h"] is not None else 0.0),
            "articles": sorted(articles.values(), key=lambda a: str(a["seendate"]), reverse=True)[:HEADLINES_PER_ZONE],
            "updated_at": max(read).isoformat() if read else now.isoformat(),
        }
        await getattr(redis_client, "raw", redis_client).set(key, json.dumps(reading), ex=LIVE_TTL_SEC)


async def poll_gdelt(session: aiohttp.ClientSession, redis_client: Any) -> int:
    """Reads the quarter hours not yet read, newest first, and brings every zone up to date. The number read.

    Raises FeedError when GDELT cannot be reached; what was read before that is kept.
    """
    raw = getattr(redis_client, "raw", redis_client)
    now = datetime.now(timezone.utc)
    due = slots_due(now)
    counts = {slot: c for slot, c in (await _stored_counts(redis_client)).items() if slot >= due[-1]}
    headlines: Dict[str, List[Dict[str, Any]]] = {}
    done = 0
    try:
        for slot in due:
            if slot in counts:
                continue
            try:
                counts[slot] = await _read_slot(session, slot)
                if now - slot <= HEADLINES_BACK:
                    await _read_headlines(session, slot, headlines)
            except (NotThere, FileError) as exc:
                if slot not in counts:
                    if now - slot < SLOT_GIVE_UP:
                        continue                     # asked again next pass
                    counts[slot] = None
                dropped("collector.news.conflict.gdelt_file", "a GDELT file is missing or unreadable", logger, detail=f"{slot_key(slot)}: {exc}")
                _collector_metrics("collector-news").rejected("gdelt_file")
            await raw.hset(GDELT_COUNTS_KEY, slot_key(slot), json.dumps(counts[slot]))
            done += 1
            if done % SLOTS_PER_UPDATE == 0:
                await _store_zones(redis_client, counts, headlines)
            await asyncio.sleep(GDELT_PAUSE_SEC)
    finally:
        if done:
            await _store_zones(redis_client, counts, headlines)
    old = [k for k in await _stored_counts(redis_client) if k < due[-1]]
    if old:
        await raw.hdel(GDELT_COUNTS_KEY, *(slot_key(k) for k in old))
    await raw.expire(GDELT_COUNTS_KEY, DAYS_KEPT * 86400)
    newest = max((slot for slot, c in counts.items() if c is not None), default=None)
    if newest is None or now - newest > GDELT_STALE:
        raise FeedError(f"the newest file read is from {newest:%d %b %H:%M} UTC" if newest else "no file could be read")
    return done


async def _daily_lists(session: aiohttp.ClientSession) -> Tuple[List[Dict[str, Any]], List[str]]:
    """The warnings in NGA's five daily lists, and why any list could not be read."""
    found: List[Dict[str, Any]] = []
    problems: List[str] = []
    for file, (area, _) in MEMO_AREAS.items():
        try:
            found += parse_memo(await _get_text(session, NGA_MEMO_URL.format(file=file)), file, datetime.now(timezone.utc))[1]
        except (FeedError, MemoError) as exc:
            problems.append(f"{area}: {exc}")
    return found, problems


async def poll_nav_warnings(session: aiohttp.ClientSession, redis_client: Any) -> int:
    """Active NGA warnings inside a zone or of a military kind. Count stored, or -1 when no list could be read.

    The API first, then the daily lists its maintenance page points to.
    """
    source, error = "api", None
    try:
        rows = (await _get_json(session, NGA_WARNINGS_URL)).get("broadcast-warn")
        if not isinstance(rows, list) or not rows:
            raise FeedError("the answer holds no warnings")
    except FeedError as api_error:
        source = "daily lists"
        rows, problems = await _daily_lists(session)
        logger.warning("Navigational warnings: the NGA API gave no answer (%s); %d warnings from its daily lists", api_error, len(rows))
        if problems:
            error = f"API {api_error}; daily lists {'; '.join(problems)}"
            dropped("collector.news.conflict.nav", "a daily list could not be read", logger, detail=error)
            _collector_metrics("collector-news").rejected("nga_warnings")
    await _record(redis_client, "nga_warnings", error)
    if not rows:
        return -1
    kept = []
    for w in rows:
        text = str(w.get("text") or "")
        info = classify_warning(text)
        if not info["zone_id"] and not info["military"]:
            continue
        if not info["centroid"]:
            continue
        kept.append({
            "id": f"{w.get('navArea')} {w.get('msgNumber')}/{w.get('msgYear')}",
            "nav_area": w.get("navArea"),
            "area": info["area"],
            "text": text[:900],
            "centroid": info["centroid"],
            "points": info["points"][:16],
            "zone_id": info["zone_id"],
            "military": info["military"],
            "issued": w.get("issueDate"),
        })
    raw = getattr(redis_client, "raw", redis_client)
    await raw.set(
        NAV_WARNINGS_KEY,
        json.dumps({"updated_at": datetime.now(timezone.utc).isoformat(), "source": source, "warnings": kept}),
        ex=LIVE_TTL_SEC,
    )
    return len(kept)


async def _watch_warnings(session: aiohttp.ClientSession, redis_client: Any) -> None:
    while True:
        try:
            n = await poll_nav_warnings(session, redis_client)
            if n >= 0:
                logger.info(f"Navigational warnings: {n} in zones or military")
        except Exception as exc:
            swallowed("collector.news.conflict.nav", exc, logger)
        await asyncio.sleep(NAV_CYCLE_SEC)


async def _watch_zones(session: aiohttp.ClientSession, redis_client: Any) -> None:
    while True:
        error: Optional[str] = None
        try:
            done = await poll_gdelt(session, redis_client)
            logger.info("Conflict zones: %d quarter hours of GDELT reports read", done)
        except FeedError as exc:
            error = str(exc)
            dropped("collector.news.conflict.gdelt", "GDELT's files could not be read", logger, detail=error)
            _collector_metrics("collector-news").rejected("gdelt")
        except Exception as exc:
            error = f"{type(exc).__name__} while storing"
            swallowed("collector.news.conflict.zone", exc, logger)
        await _record(redis_client, "gdelt", error)
        await asyncio.sleep(GDELT_CYCLE_SEC)


async def run_conflict_monitor(redis_client: Any) -> None:
    """The warnings hourly and the zones every quarter hour, side by side so that neither waits for the other's failures."""
    FEED_STATUS.update(await _stored(redis_client, FEED_STATUS_KEY))
    async with aiohttp.ClientSession() as session:
        await asyncio.gather(_watch_warnings(session, redis_client), _watch_zones(session, redis_client))


__all__ = ["FEED_STATUS", "FeedError", "NotThere", "poll_gdelt", "poll_nav_warnings", "run_conflict_monitor"]
