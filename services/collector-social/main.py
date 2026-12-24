"""
services/collector-social/main.py

PRIMARY-SOURCE SOCIAL & OSINT COLLECTOR
=======================================
Ingests real-time breaking social signals from curated accounts and channels:
1. Telegram Public Channels (Geopolitical OSINT & Maritime channels)
2. Reddit Subreddits (Geopolitical & Financial communities via JSON feeds)
3. X/Twitter Curated Feeds (High-signal breaking OSINT & TradFi accounts)

Publishes RawEvents with `source_type: "primary_social"` to Kafka topic: `events.raw.social`.
Deduplication via Redis sorted set with timestamp score and TTL.
"""

import asyncio
import hashlib
import html
import itertools
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import List, Optional, Tuple

import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.logging import setup_sentinel_logging
logger = setup_sentinel_logging("collector.social", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils import source_time
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.reddit_feed import parse_reddit_atom
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.tasks import safe_create_task

POLL_INTERVAL_SEC = 60
DEDUP_TTL_DAYS = 14

# ── CURATED TELEGRAM PUBLIC CHANNELS ──────────────────────────────────────────
# High-signal OSINT, maritime tracking, and geopolitical breaking channels
TELEGRAM_CHANNELS = [
    ("OSINTtechnical", "geopolitical", 0.70),
    ("BellumActaNews", "geopolitical", 0.65),
    ("MaritimeExecutive", "maritime", 0.75),
    ("IntelDoge", "geopolitical", 0.65),
    ("ClashReport", "defense", 0.65),
    ("MiddleEastEye", "geopolitical", 0.60),
    ("warmonitors", "defense", 0.60),
]

# ── CURATED REDDIT SUBREDDITS ─────────────────────────────────────────────────
# Financial, options flow, commodities, and geopolitical communities
REDDIT_SUBREDDITS = [
    ("geopolitics", "geopolitical", 0.70),
    ("wallstreetbets", "financial", 0.50),
    ("options", "financial", 0.65),
    ("worldnews", "geopolitical", 0.60),
    ("stocks", "financial", 0.60),
    ("energy", "energy", 0.70),
    ("commodities", "commodities", 0.70),
]

REDDIT_USER_AGENT = "python:sentinel-market-intel:v1.0 (personal research)"
_reddit_turn = itertools.count()
# Retired 4 Dec 2026: every subreddit's anonymous feed has answered 404 since 17 Nov, and the supported route needs an account the owner has not made.
# Stored posts are kept. REDDIT_ENABLED=1 polls again (shared/utils/source_health.py RETIRED holds the reason shown in source health).
REDDIT_ENABLED = os.getenv("REDDIT_ENABLED", "0").strip() == "1"
# No default: nitter.net has answered 410 Gone to every feed, and an empty bridge
# was six failed calls a minute for nothing.
TWITTER_BRIDGE = os.getenv("TWITTER_RSS_BRIDGE_URL", "").rstrip("/")

# ── CURATED X/TWITTER BREAKING HANDLES ────────────────────────────────────────
TWITTER_HANDLES = [
    ("sentdefender", "geopolitical", 0.65),
    ("DeItaone", "financial", 0.80),
    ("FirstSquawk", "financial", 0.75),
    ("Schuldensuehn", "macro", 0.75),
    ("KobeissiLetter", "financial", 0.70),
    ("AuroraIntel", "geopolitical", 0.65),
]


class SocialDeduplicator:
    def __init__(self, redis_client):
        self.redis = redis_client
        self.key = "sentinel:seen:social"

    async def is_seen(self, item_id: str) -> bool:
        if not self.redis:
            return False
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            score = await raw_redis.zscore(self.key, item_id)
            return score is not None
        except Exception as exc:
            # Unknown is not new: every poll of an outage used to publish the whole page again. Nothing is marked, so the next poll asks again.
            swallowed("collector_social.seen_unreadable", exc, logger)
            return True

    async def mark_seen(self, item_id: str):
        if not self.redis:
            return
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            now = time.time()
            pipe = raw_redis.pipeline()
            pipe.zadd(self.key, {item_id: now})
            # Prune entries older than DEDUP_TTL_DAYS
            cutoff = now - (DEDUP_TTL_DAYS * 86400)
            pipe.zremrangebyscore(self.key, 0, cutoff)
            await pipe.execute()
        except Exception as e:
            logger.debug(f"Social dedup mark warning: {e}")


# ── TELEGRAM SCRAPER ─────────────────────────────────────────────────────────

RE_TG_TEXT = re.compile(r'<div class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', re.DOTALL)
RE_CLEAN_HTML = re.compile(r'<[^<]+?>')
RE_TG_TIME = re.compile(r'<time[^>]*\bdatetime="([^"]+)"')


def _rss_time(raw: Optional[str]) -> Optional[datetime]:
    try:
        return parsedate_to_datetime(raw) if raw else None
    except (TypeError, ValueError):
        return None


def telegram_posts(page: str) -> List[Tuple[str, Optional[str]]]:
    """(text as shown, the post's own time) for each text post, oldest first. The time follows its text and precedes the next post's."""
    found = list(RE_TG_TEXT.finditer(page))
    posts = []
    for i, m in enumerate(found):
        end = found[i + 1].start() if i + 1 < len(found) else len(page)
        stamp = RE_TG_TIME.search(page, m.end(), end)
        posts.append((RE_CLEAN_HTML.sub("", m.group(1)).strip(), stamp.group(1) if stamp else None))
    return posts


async def poll_telegram_channel(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: SocialDeduplicator,
    channel: str,
    category: str,
    reliability: float,
) -> int:
    """Scrapes recent posts from a public Telegram channel via web preview."""
    url = f"https://t.me/s/{channel}"
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    new_count = 0

    try:
        async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                dropped("collector_social.telegram", f"http_{resp.status}", logger, detail=channel)
                _collector_metrics("collector-social").upstream_error("telegram")
                return 0
            page = await resp.text()

        now = datetime.now(timezone.utc)
        for clean_text, posted in telegram_posts(page)[-10:]:  # Evaluate last 10 posts
            if not clean_text or len(clean_text) < 15:
                continue

            # Hashed before the entities are decoded, as it always was, so the posts already seen stay seen.
            post_hash = hashlib.sha256(f"tg:{channel}:{clean_text[:120]}".encode("utf-8")).hexdigest()[:16]
            if await dedup.is_seen(post_hash):
                continue
            clean_text = html.unescape(clean_text)
            stamp = source_time.resolve(now, posted, limit=source_time.LIVE_LIMIT["telegram"])
            if stamp.stale:
                dropped("collector_social.telegram_stale", "a post older than the live window was not published", logger, detail=channel)
                await dedup.mark_seen(post_hash)
                continue

            event = RawEvent(
                source="telegram",
                occurred_at=stamp.at,
                raw_payload={
                    "title": clean_text[:120] + ("..." if len(clean_text) > 120 else ""),
                    "summary": clean_text[:800],
                    "url": f"https://t.me/{channel}",
                    "author": f"@{channel}",
                    "channel": channel,
                    "time_basis": stamp.basis,
                    "platform": "telegram",
                    "source_type": "primary_social",
                    "category": category,
                    "reliability": reliability,
                    "epistemic_confidence": reliability,
                    "tags": ["social", "telegram", f"channel:{channel}", category],
                }
            )

            await producer.send(Topics.RAW_SOCIAL, event.model_dump(), key=channel)
            await dedup.mark_seen(post_hash)   # only once the broker has it
            _collector_metrics("collector-social").ingested(source="telegram")
            new_count += 1

    except Exception as e:
        swallowed("collector_social.telegram_poll", e, logger, detail=channel)
        _collector_metrics("collector-social").upstream_error("telegram")

    return new_count


# ── REDDIT SUBREDDIT POLLER ──────────────────────────────────────────────────

async def poll_reddit_subreddit(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: SocialDeduplicator,
    subreddit: str,
    category: str,
    reliability: float,
) -> int:
    """Polls recent submissions from a subreddit's public Atom feed.

    The JSON endpoint has answered 403 since 29 Oct 2026, and every refusal
    returned 0 uncounted. The feed answers a User-Agent in the form Reddit's rules
    ask for; a burst across subreddits gets a 429, hence one subreddit a cycle."""
    url = f"https://www.reddit.com/r/{subreddit}/new/.rss?limit=15"
    headers = {"User-Agent": REDDIT_USER_AGENT}
    new_count = 0

    try:
        async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                dropped("collector_social.reddit", f"http_{resp.status}", logger, detail=subreddit)
                # The upstream refused us, not a parse failure of ours: count it
                # where the dashboard looks. 1,504 http_404 drops went by with
                # collector_upstream_errors_total at 0 because only dropped()
                # was called.
                _collector_metrics("collector-social").upstream_error("reddit")
                return 0
            feed = await resp.text()

        for p_data in parse_reddit_atom(feed):
            post_id = p_data["id"]
            title = p_data["title"]
            selftext = p_data["selftext"]
            permalink = p_data["permalink"]
            author = p_data["author"]
            created_utc = p_data["created_utc"]

            if not post_id or not title:
                _collector_metrics("collector-social").rejected("reddit_entry_missing_id_or_title")
                continue

            item_key = f"reddit:{subreddit}:{post_id}"
            if await dedup.is_seen(item_key):
                continue

            stamp = source_time.resolve(datetime.now(timezone.utc), datetime.fromtimestamp(created_utc, tz=timezone.utc),
                                        limit=source_time.LIVE_LIMIT["telegram"])
            if stamp.stale:
                await dedup.mark_seen(item_key)
                dropped("collector_social.reddit_stale", "a post older than the live window was not published", logger, detail=subreddit)
                continue

            event = RawEvent(
                source="reddit",
                occurred_at=stamp.at,
                raw_payload={
                    "time_basis": stamp.basis,
                    "title": title,
                    "summary": selftext[:800] if selftext else title,
                    "url": f"https://reddit.com{permalink}",
                    "author": f"u/{author}",
                    "subreddit": subreddit,
                    "platform": "reddit",
                    "source_type": "primary_social",
                    "category": category,
                    "reliability": reliability,
                    "epistemic_confidence": reliability,
                    "tags": ["social", "reddit", f"r/{subreddit}", category],
                }
            )

            await producer.send(Topics.RAW_SOCIAL, event.model_dump(), key=subreddit)
            await dedup.mark_seen(item_key)   # only once the broker has it
            _collector_metrics("collector-social").ingested(source="reddit")
            new_count += 1

    except Exception as e:
        swallowed("collector_social.reddit", e, logger, detail=subreddit)

    return new_count


# ── 3. CURATED X/TWITTER SYNDICATED POLLER ───────────────────────────────────

async def poll_twitter_handle(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: SocialDeduplicator,
    handle: str,
    category: str,
    reliability: float,
) -> int:
    """
    Polls curated high-signal X/Twitter handles via public syndication/Nitter bridges.
    Gracefully defers if upstream endpoints are unreachable or unconfigured.
    """
    new_count = 0
    url = f"{TWITTER_BRIDGE}/{handle}/rss"

    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status != 200:
                return 0
            xml_text = await resp.text()

        import xml.etree.ElementTree as ET
        root = ET.fromstring(xml_text)
        items = root.findall(".//item")

        for item in items[:10]:
            title = (item.find("title").text if item.find("title") is not None else "").strip()
            desc = (item.find("description").text if item.find("description") is not None else "").strip()
            link = (item.find("link").text if item.find("link") is not None else f"https://x.com/{handle}").strip()
            guid = (item.find("guid").text if item.find("guid") is not None else link).strip()

            if not title and not desc:
                continue

            item_key = f"twitter:{handle}:{guid}"
            if await dedup.is_seen(item_key):
                continue

            clean_text = re.sub(r"<[^>]+>", "", desc or title).strip()
            stamp = source_time.resolve(datetime.now(timezone.utc), _rss_time(item.findtext("pubDate")), limit=source_time.LIVE_LIMIT["telegram"])
            if stamp.stale:
                await dedup.mark_seen(item_key)
                dropped("collector_social.twitter_stale", "a post older than the live window was not published", logger, detail=handle)
                continue
            event = RawEvent(
                source="twitter",
                occurred_at=stamp.at,
                raw_payload={
                    "time_basis": stamp.basis,
                    "title": title or clean_text[:80],
                    "summary": clean_text[:800],
                    "url": link,
                    "author": f"@{handle}",
                    "platform": "twitter",
                    "source_type": "primary_social",
                    "category": category,
                    "reliability": reliability,
                    "epistemic_confidence": reliability,
                    "tags": ["social", "twitter", f"@{handle}", category],
                }
            )
            await producer.send(Topics.RAW_SOCIAL, event.model_dump(), key=handle)
            await dedup.mark_seen(item_key)   # only once the broker has it
            _collector_metrics("collector-social").ingested(source="twitter")
            new_count += 1

    except Exception as e:
        swallowed("collector_social.twitter_poll", e, logger, detail=handle)

    return new_count


# ── MAIN ORCHESTRATION ───────────────────────────────────────────────────────

async def collect_social_cycle(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: SocialDeduplicator,
) -> int:
    """Executes a full social polling cycle across Telegram, Reddit, and curated X feeds."""
    tasks = []

    for channel, cat, rel in TELEGRAM_CHANNELS:
        tasks.append(poll_telegram_channel(session, producer, dedup, channel, cat, rel))

    if REDDIT_ENABLED:
        sub, cat, rel = REDDIT_SUBREDDITS[next(_reddit_turn) % len(REDDIT_SUBREDDITS)]
        tasks.append(poll_reddit_subreddit(session, producer, dedup, sub, cat, rel))

    if TWITTER_BRIDGE:
        for handle, cat, rel in TWITTER_HANDLES:
            tasks.append(poll_twitter_handle(session, producer, dedup, handle, cat, rel))

    results = await asyncio.gather(*tasks, return_exceptions=True)
    total_new = sum(r for r in results if isinstance(r, int))
    return total_new


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL Social & Primary-Source OSINT Collector")
    logger.info(f"Telegram Channels: {len(TELEGRAM_CHANNELS)} | Subreddits: {len(REDDIT_SUBREDDITS) if REDDIT_ENABLED else 'retired'} | Curated X Feeds: {len(TWITTER_HANDLES)}")
    logger.info("=" * 60)

    producer = SentinelProducer(service_name="collector-social")
    await producer.start()

    redis_client = await get_redis()
    dedup = SocialDeduplicator(redis_client)

    # §1.1 Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-social")
    await metrics.start(redis_client)
    # Per-leg freshness in the heartbeat: Telegram keeps the collector-level
    # last-success fresh while Reddit is dead, so the leg has to be named.
    metrics.expect_sources("telegram", *(("twitter",) if TWITTER_BRIDGE else ()), *(("reddit",) if REDDIT_ENABLED else ()))
    hb_task = safe_create_task(start_heartbeat_task(
        redis_client, "collector-social",
        metadata=lambda: {"source_age_sec": metrics.source_freshness(), **metrics.snapshot()},
    ))

    # Record-only retail attention, once a day (retail_attention.py): its own task, so a slow pass never delays the polls.
    from retail_attention import run_forever as _retail_attention_forever
    retail_task = safe_create_task(_retail_attention_forever(redis_client), name="retail-attention")

    connector = aiohttp.TCPConnector(limit=20)
    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            cycle = 0
            while True:
                cycle += 1
                t0 = time.time()
                try:
                    new_events = await collect_social_cycle(session, producer, dedup)
                    elapsed = time.time() - t0
                    logger.info(f"Social Poll Cycle #{cycle}: Ingested {new_events} primary-source posts in {elapsed:.1f}s")
                except Exception as e:
                    logger.error(f"Social collection cycle error: {e}", exc_info=True)

                await asyncio.sleep(POLL_INTERVAL_SEC)
    finally:
        hb_task.cancel()
        retail_task.cancel()
        await producer.close()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())
