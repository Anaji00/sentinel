"""
services/collector-news/conflict.py

Live readings for the conflict zones in shared/utils/conflict_zones.py.

Two sources, both public and keyless, chosen because they see what AIS cannot:
terrestrial AIS is volunteer-fed and on this deployment delivered one Strait of
Hormuz event in thirty days, while the war there was in the news daily.

  GDELT DOC 2.0   per zone, the latest English headlines that name the place
                  and a conflict term, and the hourly article volume over seven
                  days in every language -- the baseline a zone's trend is
                  measured against. One request every five minutes; see below.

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
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Tuple
from urllib.parse import urlencode

import aiohttp

from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.conflict_zones import (
    FEED_STATUS_KEY, LIVE_TTL_SEC, NAV_WARNINGS_KEY, ZONE_LIVE_KEY, ZONES, ConflictZone,
    assess_status, classify_warning, daily_volumes, gdelt_query,
)
from shared.utils.feed_status import http_reason, next_status
from shared.utils.nga_memos import MEMO_AREAS, NGA_MEMO_URL, MemoError, parse_memo
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.news.conflict")

GDELT_DOC_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
NGA_WARNINGS_URL = "https://msi.nga.mil/api/publications/broadcast-warn?output=json&status=A"

# GDELT asks for one request per 5 seconds, and in practice refuses clients far
# slower than that: at 15-second spacing, bursts of up to 26 requests, each
# cycle was refused at its first request and began again at the first zone, so
# 12 of 13 zones never got a reading (25 Dec 2026). So there are no bursts: one
# request every five minutes, always the reading that has waited longest, which
# comes round to every zone in a little over two hours. A 429 waits longer and
# asks for the same reading again.
GDELT_SPACING_SEC = 5 * 60
BACKOFF_START_SEC = 10 * 60
BACKOFF_MAX_SEC = 60 * 60
NAV_CYCLE_SEC = 60 * 60
HEADLINES_PER_ZONE = 20
USER_AGENT = "SENTINEL Intelligence Platform/1.0"

VOLUME, HEADLINES = "volume", "headlines"
STAMP_FIELD = {VOLUME: "volume_updated_at", HEADLINES: "articles_updated_at"}
Reading = Tuple[str, str]                    # zone id, VOLUME or HEADLINES

# Each source's status, for the gateway and the heartbeat (shared/utils/feed_status.py).
FEED_STATUS: Dict[str, Dict[str, Any]] = {}


class FeedError(Exception):
    """The upstream did not give a usable answer; the text says why."""


class RateLimited(FeedError):
    """The upstream answered 429; the caller should stop and back off."""


async def _get_text(session: aiohttp.ClientSession, url: str) -> str:
    """GET a page, or raise FeedError with the reason."""
    try:
        async with session.get(
            url, timeout=aiohttp.ClientTimeout(total=45), headers={"User-Agent": USER_AGENT},
        ) as resp:
            if resp.status == 429:
                raise RateLimited("HTTP 429: too many requests")
            text = await resp.text(errors="ignore")
            if resp.status != 200:
                raise FeedError(http_reason(resp.status, text))
            return text
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        raise FeedError(f"request failed: {type(exc).__name__}") from exc


async def _get_json(session: aiohttp.ClientSession, url: str) -> Dict[str, Any]:
    """GET and decode a JSON object. GDELT answers some errors with plain text."""
    text = await _get_text(session, url)
    try:
        payload = json.loads(text, strict=False)
    except ValueError as exc:
        if "limit requests" in text[:300].lower():
            raise RateLimited("asked to limit requests") from exc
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


def _gdelt_url(query: str, **params: str) -> str:
    return f"{GDELT_DOC_URL}?{urlencode({'query': query, 'format': 'json', **params})}"


def _articles(payload: Any) -> List[Dict[str, Any]]:
    out = []
    for a in (payload or {}).get("articles") or []:
        title = str(a.get("title") or "").strip()
        url = str(a.get("url") or "").strip()
        if not title or not url:
            continue
        out.append({
            "title": title,
            "url": url,
            "domain": a.get("domain"),
            "seendate": a.get("seendate"),
            "sourcecountry": a.get("sourcecountry"),
        })
    return out


def _hourly(payload: Any) -> List[tuple]:
    series = ((payload or {}).get("timeline") or [{}])[0].get("data") or []
    return [(str(p.get("date")), float(p.get("value") or 0)) for p in series if p.get("date")]


async def poll_reading(session: aiohttp.ClientSession, redis_client: Any, zone: ConflictZone, kind: str) -> None:
    """One request: a zone's seven-day volume or its latest headlines, merged into its stored reading. Raises FeedError."""
    query = gdelt_query(zone)
    now = datetime.now(timezone.utc).isoformat()
    # Headlines in English for the reader; the volume counts every language.
    if kind == VOLUME:
        hourly = _hourly(await _get_json(session, _gdelt_url(query, mode="timelinevolraw", timespan="7d")))
        if not hourly:
            raise FeedError("the answer holds no volume series")
        last_24h, baseline = daily_volumes(hourly)
        fresh: Dict[str, Any] = {"volume_24h": last_24h, "baseline_daily": baseline, "volume_series": [v for _, v in hourly][-168:]}
    else:
        fresh = {"articles": _articles(await _get_json(session, _gdelt_url(
            f"{query} sourcelang:english", mode="artlist", timespan="24h",
            sort="datedesc", maxrecords=str(HEADLINES_PER_ZONE),
        )))}
    key = ZONE_LIVE_KEY.format(zone_id=zone.zone_id)
    reading = {**await _stored(redis_client, key), **fresh, STAMP_FIELD[kind]: now, "updated_at": now, "query": query}
    reading.update(assess_status(zone.prior, float(reading.get("volume_24h") or 0.0),
                                 float(reading.get("baseline_daily") or 0.0)))
    await getattr(redis_client, "raw", redis_client).set(key, json.dumps(reading), ex=LIVE_TTL_SEC)


def next_reading(tried: Mapping[Reading, float]) -> Reading:
    """The reading asked for longest ago; volumes, which carry a zone's status, before headlines when equal."""
    return min(((z.zone_id, kind) for kind in (VOLUME, HEADLINES) for z in ZONES), key=lambda r: tried.get(r, 0.0))


async def _read_times(redis_client: Any) -> Dict[Reading, float]:
    """When each stored reading was made, so a restart goes on where the last run stopped."""
    out: Dict[Reading, float] = {}
    for zone in ZONES:
        stored = await _stored(redis_client, ZONE_LIVE_KEY.format(zone_id=zone.zone_id))
        for kind, field in STAMP_FIELD.items():
            if stored.get(field):                    # without a stamp it was never read, and goes first
                out[(zone.zone_id, kind)] = datetime.fromisoformat(stored[field]).timestamp()
    return out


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


def next_backoff(current: float) -> float:
    """The wait after a 429: ten minutes, doubling, at most an hour."""
    return BACKOFF_START_SEC if current <= 0 else min(BACKOFF_MAX_SEC, current * 2)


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
    """One GDELT request at a time, evenly spaced, for ever."""
    zones = {z.zone_id: z for z in ZONES}
    tried = await _read_times(redis_client)
    backoff = 0.0
    while True:
        # Before the first request too: a service that restarts often must not ask more often.
        await asyncio.sleep(backoff or GDELT_SPACING_SEC)
        reading = next_reading(tried)
        error: Optional[str] = None
        try:
            await poll_reading(session, redis_client, zones[reading[0]], reading[1])
        except RateLimited as exc:
            backoff, error = next_backoff(backoff), str(exc)
            logger.warning("GDELT refused %s of %s (rate limit); next try in %.0f min", reading[1], reading[0], backoff / 60)
            await _record(redis_client, "gdelt", error)
            continue
        except FeedError as exc:
            error = str(exc)
            dropped("collector.news.conflict.zone", "GDELT gave no usable answer", logger, detail=f"{reading[0]}: {error}")
            _collector_metrics("collector-news").rejected("gdelt_zone")
        except Exception as exc:
            error = f"{type(exc).__name__} while storing"
            swallowed("collector.news.conflict.zone", exc, logger, detail=reading[0])
        # Marked on failure as well, so one zone GDELT cannot answer for does not hold up the rest.
        tried[reading] = time.time()
        backoff = 0.0
        await _record(redis_client, "gdelt", error)
        if error is None:
            logger.info("Conflict zones: %s of %s stored", reading[1], reading[0])


async def run_conflict_monitor(redis_client: Any) -> None:
    """The warnings hourly and the zones in turn, side by side so that neither waits for the other's failures."""
    FEED_STATUS.update(await _stored(redis_client, FEED_STATUS_KEY))
    async with aiohttp.ClientSession() as session:
        await asyncio.gather(_watch_warnings(session, redis_client), _watch_zones(session, redis_client))


__all__ = ["FEED_STATUS", "FeedError", "RateLimited", "next_backoff", "next_reading", "poll_nav_warnings", "poll_reading",
           "run_conflict_monitor"]
