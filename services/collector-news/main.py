"""
services/collector-news/main.py
 
NEWS & RSS COLLECTOR
====================
Polls RSS feeds from 20+ sources.
Deduplicates by URL hash.
Pushes RawEvents to Kafka topic: raw.news
 
FIX (code review): URL deduplication now uses a Redis sorted set with
  timestamps as scores instead of a plain set with no TTL. The old set
  grew forever — a URL first seen two years ago kept its hash in Redis
  permanently, wasting memory and preventing re-ingestion if a source
  deletes and re-publishes content (common for corrections).
  New approach: hash → zadd with current Unix timestamp as score.
  Lookup: zscore (O(1)). Cleanup: zremrangebyscore removes entries older
  than DEDUP_WINDOW_DAYS on each cycle (runs once per full poll round).
"""
 
import asyncio
import hashlib
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple
 
import aiohttp
import feedparser
from dotenv import load_dotenv
 
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")
 
from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("collector.news", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))
 
from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils import ofac_actions, source_coverage, source_time, switches
from shared.utils.feed_status import failing_feeds
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.metrics import MetricsCollector
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import dropped, swallowed

try:
    from conflict import FEED_STATUS as CONFLICT_FEED_STATUS, run_conflict_monitor
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    _cf_spec = _ilu.spec_from_file_location("conflict", Path(__file__).resolve().parent / "conflict.py")
    _cf_mod = _ilu.module_from_spec(_cf_spec)
    _cf_spec.loader.exec_module(_cf_mod)
    run_conflict_monitor = _cf_mod.run_conflict_monitor
    CONFLICT_FEED_STATUS = _cf_mod.FEED_STATUS
 
POLL_INTERVAL      = 120   # seconds between full feed cycles
DEDUP_WINDOW_DAYS  = 30    # URLs older than this are forgotten and re-ingestible


# Probed on 4 October from this container: ten feeds that had returned 403, 404,
# 500 or an empty channel for days were removed (AP, TankerTrackers, Seatrade,
# Lloyd's List, RFE/RL, Unusual Whales, State Department, CISA, Chatham House,
# Cyber Defense Magazine), and three that had moved were repointed (Maritime
# Executive, Nikkei Asia, OFAC). The additions at the end were chosen by running
# their live items through the news-to-instrument bridge: the share that named
# a quoted company or a commodity is noted beside each, against 20% for
# cnbc_world and 4% for aljazeera.
FEEDS = [
    # ─── WIRE SERVICES ───
# ─── WIRE SERVICES (Reuters Replacements) ───
    ("bbc_world",       "http://feeds.bbci.co.uk/news/world/rss.xml",         "wire",       0.95),
    ("bbc_business",    "http://feeds.bbci.co.uk/news/business/rss.xml",      "financial",  0.95),
    ("france24",        "https://www.france24.com/en/rss",                    "wire",       0.92),
    ("npr_world",       "https://feeds.npr.org/1004/rss.xml",                 "wire",       0.95),
    ("guardian_world",  "https://www.theguardian.com/world/rss",              "wire",       0.92),
    ("aljazeera",       "https://www.aljazeera.com/xml/rss/all.xml",          "wire",       0.95),
    ("nyt_world",       "https://rss.nytimes.com/services/xml/rss/nyt/World.xml", "wire",   0.90),

    # ─── MARITIME & LOGISTICS ───
    ("maritime_exec",   "https://maritime-executive.com/articles.rss",            "maritime",   0.90),
    ("gcaptain",        "https://gcaptain.com/feed",                          "maritime",   0.85),
    ("splash247",       "https://splash247.com/feed/",                        "maritime",   0.85),  # 20%
    ("hellenic_shipping", "https://www.hellenicshippingnews.com/feed/",       "maritime",   0.80),  # 20%

    # ─── GEOPOLITICS & DEFENSE ───
    ("bellingcat",      "https://www.bellingcat.com/feed",                    "osint",      0.88),
    ("al_monitor",      "https://www.al-monitor.com/rss",                     "geopolitic", 0.82),
    ("war_on_rocks",    "https://warontherocks.com/feed",                     "defense",    0.85),
    ("defense_news",    "https://www.defensenews.com/arc/outboundfeeds/rss/", "defense",    0.88),

    # ─── MACRO FINANCE & MARKETS ───
    ("ft_markets",      "https://www.ft.com/?format=rss",                     "financial",  0.92),
    # feeds.a.dj.com still answers, with nothing newer than 27 January 2025.
    ("wsj_markets",     "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain", "financial",  0.92),
    ("cnbc_world",      "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114", "financial", 0.85),
    ("cnbc_finance",    "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664", "financial", 0.88),
    # /news/rssindex has answered 404 since 23 Sep 2026 (about 1,000 headlines a day lost).
    ("yahoo_finance",   "https://feeds.finance.yahoo.com/rss/2.0/headline?s=^GSPC,^DJI,^IXIC,^RUT&region=US&lang=en-US", "financial",  0.85),
    ("zerohedge",       "https://feeds.feedburner.com/zerohedge/feed",        "financial",  0.60),

    ("seekingalpha_currents", "https://seekingalpha.com/market_currents.xml", "financial", 0.80),   # 86%
    ("cnbc_tech",       "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19854910", "financial", 0.88),  # 50%
    ("cnbc_earnings",   "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839135", "financial", 0.88),  # 40%
    ("cnbc_energy",     "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19836768", "financial", 0.88),  # 40%
    # marketwatch_pulse retired 30 Dec 2026: nothing newer than 3 July 2025. MARKETWATCH_BULLETINS reads the bulletins instead.

    # ─── ENERGY & COMMODITIES ───
    ("eia_today",       "https://www.eia.gov/rss/todayinenergy.xml",          "official",   0.97),  # 64%
    ("oilprice",        "https://oilprice.com/rss/main",                      "financial",  0.75),  # 40%

    # ─── APAC FINANCIAL WIRES ───
    ("nikkei_asia",     "https://asia.nikkei.com/rss/feed/nar",       "financial",  0.95),
    ("scmp_markets",    "https://www.scmp.com/rss/91/feed",                   "financial",  0.90),
    # 16 Dec 2026 (X4): the Korea fund fell 10% on 15 Dec and no stored source explained it.
    ("yonhap",          "https://en.yna.co.kr/RSS/news.xml",                  "wire",       0.92),

    # ─── CYBERSECURITY & INFRASTRUCTURE ───
    ("bleeping_comp",   "https://www.bleepingcomputer.com/feed/",             "cyber",      0.90),
    ("krebs_security",  "https://krebsonsecurity.com/feed/",                  "cyber",      0.95),
    ("hacker_news",     "https://feeds.feedburner.com/TheHackersNews",        "cyber",      0.85),

    # ─── CRYPTO & PREDICTION CATALYSTS ───
    ("coindesk",        "https://www.coindesk.com/arc/outboundfeeds/rss/",    "crypto",     0.85),
    ("cointelegraph",   "https://cointelegraph.com/rss",                      "crypto",     0.80),
    ("decrypt",         "https://decrypt.co/feed",                            "crypto",     0.80),

    # ─── OFFICIAL GOVERNMENT / REGULATORY ───
    # un_news retired 4 Dec 2026: the feed answered 404 (1,781 drops, last item 29 Nov). Stored events are kept.
    # 0% to a ticker, kept anyway: an FOMC statement moves every instrument at once.
    ("fed_press",       "https://www.federalreserve.gov/feeds/press_all.xml", "official",   0.99),
    # ofac_news retired 30 Dec 2026: OFAC ended the feed on 31 January 2025 and sends its notices by email only. Stored events are
    # kept. OFAC_RECENT_ACTIONS reads its page for the day instead (poll_ofac).

    # ─── EXPANDED GEOPOLITICS & DEFENSE ───
    ("geopolitical_futures", "https://geopoliticalfutures.com/feed/", "geopolitic", 0.90),
    ("long_war_journal", "https://www.longwarjournal.org/feed", "defense", 0.88),
    ("crisis_group",    "https://www.crisisgroup.org/rss",                     "geopolitic", 0.92),
    ("realclear_defense", "https://www.realcleardefense.com/index.xml",        "defense",    0.88),

    # ─── EXPANDED CYBERSECURITY ───
    ("dark_reading",    "https://www.darkreading.com/rss.xml",                 "cyber",      0.90),
    ("schneier",        "https://www.schneier.com/feed/atom/",                 "cyber",      0.95),

    # ─── EXPANDED OFFICIAL ───
    # 16 Dec 2026 (C4, reports/Everyday coverage pre-registration - 16 Dec.md): approvals, warnings and recalls move biotech and
    # consumer names, and 9 of the day's 41 big movers were biotech. Each URL answered 200 that day; FTC's feeds all answered 404.
    # SEC feeds are not here: SEC requests go through sec_slot() in the filings collector.
    ("fda_press",       "https://www.fda.gov/about-fda/contact-fda/stay-informed/rss-feeds/press-releases/rss.xml", "official", 0.97),
    ("fda_drugs",       "https://www.fda.gov/about-fda/contact-fda/stay-informed/rss-feeds/drugs/rss.xml", "official", 0.97),
    ("fda_medwatch",    "https://www.fda.gov/about-fda/contact-fda/stay-informed/rss-feeds/medwatch/rss.xml", "official", 0.97),
    ("fda_recalls",     "https://www.fda.gov/about-fda/contact-fda/stay-informed/rss-feeds/recalls/rss.xml", "official", 0.97),
    ("doj_press",       "https://www.justice.gov/news/rss?type=press_release&m=1", "official", 0.97),
    ("cpsc_recalls",    "https://www.cpsc.gov/Newsroom/CPSC-RSS-Feed/Recalls-RSS", "official", 0.95),

    # ─── CIVIL LIBERTIES & SURVEILLANCE (the civic watch feed, shared/utils/watch_feed.py) ───
    # Names match watch_feed.CIVIC_SOURCES: these join the feed whole.
    ("eff",             "https://www.eff.org/rss/updates.xml",                 "civic",      0.92),
    ("404media",        "https://www.404media.co/rss/",                        "civic",      0.88),
    ("therecord",       "https://therecord.media/feed",                        "civic",      0.88),
    ("themarkup",       "https://themarkup.org/feeds/rss.xml",                 "civic",      0.90),
    ("techdirt",        "https://www.techdirt.com/feed/",                      "civic",      0.75),
    ("aclu",            "https://www.aclu.org/news/feed",                      "civic",      0.90),
    ("epic",            "https://epic.org/feed/",                              "civic",      0.90),
]
if switches.set_on(switches.MARKETWATCH_BULLETINS):
    FEEDS.append(("marketwatch_bulletins", "https://feeds.content.dowjones.io/public/rss/mw_bulletins", "financial", 0.85))
# ── DEDUPLICATION ─────────────────────────────────────────────────────────────
class URLDeduplicator:
    """
    Deduplicates URLs using a Redis sorted set.
    Score = Unix timestamp of first ingestion.
    Entries older than DEDUP_WINDOW_DAYS are pruned each cycle.
 
    CONCEPTUAL OVERVIEW:
      Why Sorted Sets (ZSET)?
      Standard Redis Sets (SADD) are O(1) for checking existence, but they don't support
      efficient "range" deletion. If we used a standard Set, we'd have to scan all keys
      to find old ones (O(N)), which is slow.
      
      A Sorted Set stores pairs of (Member, Score). Here: (URL_Hash, Timestamp).
      This allows us to query "Does Hash exist?" in O(1), AND "Delete all items where
      Score < Cutoff" in O(log(N)). This creates a highly efficient "Sliding Window".
    """
    REDIS_KEY = "news:seen_urls"
    def __init__(self, redis_client):
        self._redis = redis_client
        self._local_cache = {}
        self._last_prune = 0.0
    
    @staticmethod
    def _hash(url:str) -> str:
        # Optimization: We hash URLs to fixed-length strings (16 chars) to save memory/bandwidth.
        # A 16-char hex digest is sufficiently collision-resistant for news feed urls.
        return hashlib.sha256(url.encode()).hexdigest()[:16]
    
    async def is_seen(self, url:str) -> bool:
        h = self._hash(url)
        r = self._redis
        if r:
            # ZSCORE returns the score (timestamp) if exists, or None.
            # This acts as our existence check.
            return await r.raw.zscore(self.REDIS_KEY, h) is not None
        cutoff = time.time() - DEDUP_WINDOW_DAYS * 86400
        return self._local_cache.get(h, 0) > cutoff
    
    async def mark_seen(self, url:str) -> None:
        h = self._hash(url)
        r = self._redis
        now = time.time()
        if r:
            await r.raw.zadd(self.REDIS_KEY, {h: now})
        else:
            self._local_cache[h] = now

    async def prune(self) -> None:
        """Remove entries older than DEDUP_WINDOW_DAYS. Called once per cycle."""
        now = time.time()
        # Throttling: Pruning is expensive (O(log N + M)), so we only run it once per hour.
        if now - self._last_prune < 3600:   # at most once per hour
            return
        self._last_prune = now
        cutoff = now - DEDUP_WINDOW_DAYS * 86400
        r = self._redis
        if r:
            # ZREMRANGEBYSCORE: The magic command. Instantly drops all hashes
            # where the score (timestamp) is between 0 and cutoff.
            removed = await r.raw.zremrangebyscore(self.REDIS_KEY, 0, cutoff)
            if removed:
                logger.debug(f"Dedup pruned {removed} stale URL hashes")
        else:
            stale = [k for k, ts in self._local_cache.items() if ts < cutoff]
            for k in stale:
                del self._local_cache[k]

# ── FEED POLLING ──────────────────────────────────────────────────────────────



def _entry_stamp(entry, now: datetime) -> source_time.Stamp:
    """When the item was published, else last updated, by the feed's own word. feedparser gives UTC struct_times for either."""
    times = []
    for field in ("published_parsed", "updated_parsed"):
        if entry.get(field):
            try:
                times.append(datetime(*entry[field][:6], tzinfo=timezone.utc))
            except (TypeError, ValueError) as _exc:
                swallowed("collector_news._entry_stamp", _exc)
    return source_time.resolve(now, *times, limit=source_time.LIVE_LIMIT["news"])

# Conditional GET: a feed that has not changed answers 304 with no body, so it is not downloaded, parsed or deduplicated again. Validators are
# held in process memory (a restart simply refetches once); a feed that sends none behaves exactly as before.
_VALIDATORS: Dict[str, Tuple[str, str]] = {}

# A feed that refuses many polls in a row is asked once an hour until it answers. eia_today was asked every two minutes for days after the EIA had
# closed its site to programs. A few refusals change nothing, so a feed that answers now and then keeps its place.
REFUSALS_BEFORE_REST = 10
REST_SEC = 3600
_REFUSALS: Dict[str, Tuple[int, float]] = {}             # feed name -> (refusals in a row, when the last one came)


def _resting(feed_name: str, now: float) -> bool:
    count, last = _REFUSALS.get(feed_name, (0, 0.0))
    return count >= REFUSALS_BEFORE_REST and now - last < REST_SEC


def _conditional_headers(feed_url: str) -> Dict[str, str]:
    headers = {"User-Agent": "SENTINEL Intelligence Platform/1.0"}
    etag, modified = _VALIDATORS.get(feed_url, ("", ""))
    if etag:
        headers["If-None-Match"] = etag
    if modified:
        headers["If-Modified-Since"] = modified
    return headers


def _remember_validators(feed_url: str, response_headers: Any) -> None:
    etag, modified = response_headers.get("ETag", ""), response_headers.get("Last-Modified", "")
    if etag or modified:
        _VALIDATORS[feed_url] = (etag, modified)
    else:
        _VALIDATORS.pop(feed_url, None)


async def poll_feed(
    session:     aiohttp.ClientSession,
    producer:    SentinelProducer,
    dedup:       URLDeduplicator,
    feed_name:   str,
    feed_url:    str,
    category:    str,
    reliability: float,
) -> int:
    new_count = 0
    if _resting(feed_name, time.monotonic()):
        return 0
    try:
        async with session.get(
            feed_url,
            timeout=aiohttp.ClientTimeout(total=30),
            headers=_conditional_headers(feed_url),
        ) as resp:
            if resp.status in (200, 304):
                _REFUSALS.pop(feed_name, None)
            if resp.status == 304:
                MetricsCollector.increment("collector_conditional_304:collector-news")
                return 0                      # unchanged since the validators we sent: not an error, nothing to read
            # Non-200 responses are expected occasionally (maintenance, blocks).
            # We log debug only to avoid spamming logs with transient errors.
            if resp.status != 200:
                dropped("collector_news.feed", f"http_{resp.status}", logger, detail=feed_name)
                _collector_metrics("collector-news").upstream_error(feed_name)
                refused = _REFUSALS.get(feed_name, (0, 0.0))[0] + 1
                _REFUSALS[feed_name] = (refused, time.monotonic())
                if refused == REFUSALS_BEFORE_REST:
                    logger.warning(f"{feed_name}: refused {refused} polls in a row (HTTP {resp.status}); asked once an hour until it answers")
                return 0

            headers = resp.headers
            content = await resp.text(errors='ignore')

        loop = asyncio.get_event_loop()
        feed = await loop.run_in_executor(None, feedparser.parse, content)
        
        now, newest, unsent = datetime.now(timezone.utc), None, 0
        for entry in feed.entries[:50]:
            stamp = _entry_stamp(entry, now)
            if stamp.known and (newest is None or stamp.at > newest):
                newest = stamp.at
            url = entry.get("link", "")
            # Filter: If URL has been seen in the last 30 days, skip entirely.
            if not url or await dedup.is_seen(url):
                continue

            title = str(entry.get("title", "")).strip()
            if not title:
                _collector_metrics("collector-news").rejected("entry_no_title")
                continue

            if stamp.stale:
                dropped("collector_news.stale_item", "an item older than the live window was not published", logger, variant=feed_name)
                await dedup.mark_seen(url)
                continue

            summary = str(entry.get("summary", ""))
            tags = [str(t.term) for t in entry.get("tags", []) if hasattr(t, "term")]
            author = str(entry.get("author", ""))

            event = RawEvent(
                source = feed_name,
                occurred_at = stamp.at,
                raw_payload = {
                    "title": title,
                    "summary": summary,
                    "url": url,
                    "category": category,
                    "reliability": reliability,
                    "time_basis": stamp.basis,
                    "tags": tags,
                    "author": author,
                },
            )
            # Kafka Producer: The 'key' determines the partition.
            # Using 'feed_name' ensures all news from 'Reuters' lands in the same
            # Kafka partition, preserving partial ordering if needed.
            try:
                await producer.send(Topics.RAW_NEWS, event.model_dump(mode="json"), key=feed_name)
            except Exception as e:
                logger.error(f"{feed_name}: Failed to send event — {e}")
                _collector_metrics("collector-news").upstream_error(feed_name)
                unsent += 1
                continue
            # Recorded where the publish succeeds. The metrics object is built
            # in main() and the data arrives here, which is why this counter
            # read a flat zero while the feed worked.
            _collector_metrics("collector-news").ingested(source=feed_name)
            await dedup.mark_seen(url)
            new_count += 1

        # Only once every item is with the broker: a validator kept after a failed send turned the next poll into a 304 and the item was not
        # offered again until the feed changed.
        if not unsent:
            _remember_validators(feed_url, headers)
        await source_coverage.record_newest(dedup._redis, feed_name, newest)

    except asyncio.TimeoutError:
        logger.debug(f"{feed_name}: Request timed out")
    except (aiohttp.ClientError, OSError) as e:
        # A feed host that does not resolve or refuses the connection: one line and the counter, not a traceback per failed poll (6,577 traceback lines
        # in a day, 2,612 of them "Name or service not known").
        logger.warning(f"{feed_name}: unreachable ({type(e).__name__}: {e})")
        _collector_metrics("collector-news").upstream_error(feed_name)
    except Exception as e:
        # Broad Exception Catch:
        # In a long-running collector loop, we never want one malformed feed to crash
        # the entire process. We catch, log, and return 0 so other feeds continue.
        logger.error(f"{feed_name}: {e}", exc_info=True)
    return new_count

OFAC_INTERVAL_SEC = 15 * 60
_ofac_last = float("-inf")


async def poll_ofac(session: aiohttp.ClientSession, producer: SentinelProducer, dedup: URLDeduplicator) -> int:
    """OFAC's notice for today and yesterday, published as its feed's items were."""
    global _ofac_last
    if time.monotonic() - _ofac_last < OFAC_INTERVAL_SEC:
        return 0
    _ofac_last = time.monotonic()
    now, sent = datetime.now(timezone.utc), 0
    for day in ofac_actions.days_to_read(now):
        url = ofac_actions.DAY_URL.format(day=day)
        if await dedup.is_seen(url):
            continue
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=30),
                                   headers={"User-Agent": "SENTINEL Intelligence Platform/1.0"}) as resp:
                if resp.status == 404:
                    continue                          # no notice that day
                if resp.status != 200:
                    dropped("collector_news.feed", f"http_{resp.status}", logger, detail=ofac_actions.SOURCE)
                    _collector_metrics("collector-news").upstream_error(ofac_actions.SOURCE)
                    continue
                title = ofac_actions.parse_day(await resp.text(errors="ignore"), day)
            if title is None:
                dropped("collector_news.ofac_unread", "OFAC's page for the day holds no title and date", logger, detail=url)
                continue
            stamp = source_time.resolve(now, day.isoformat())
            event = RawEvent(source=ofac_actions.SOURCE, occurred_at=stamp.at, raw_payload={
                "title": f"OFAC: {title}", "summary": "", "url": url, "category": "official", "reliability": 0.99, "time_basis": stamp.basis,
                "tags": [], "author": ""})
            await producer.send(Topics.RAW_NEWS, event.model_dump(mode="json"), key=ofac_actions.SOURCE)
            _collector_metrics("collector-news").ingested(source=ofac_actions.SOURCE)
            await dedup.mark_seen(url)
            sent += 1
        except Exception as e:
            swallowed("collector_news.ofac", e, logger)
            _collector_metrics("collector-news").upstream_error(ofac_actions.SOURCE)
    return sent


# ── MAIN LOOP ─────────────────────────────────────────────────────────────────

async def collect(producer: SentinelProducer, redis_client):
    dedup = URLDeduplicator(redis_client)
    connector = aiohttp.TCPConnector(limit=20, ttl_dns_cache=300)

    async with aiohttp.ClientSession(connector=connector) as session:
        cycle = 0
        while True:
            cycle += 1
            t0 = time.time()
            total_new = 0

            # ── CONCURRENCY ───────────────────────────────────────────────────
            # Instead of awaiting poll_feed() one by one (Sequential), we create
            # a list of coroutines and fire them all at once using `gather`.
            # This allows us to poll 20 feeds in roughly the time it takes to poll 1.
            tasks = [
                poll_feed(session, producer, dedup, name, url, cat, rel)
                for name, url, cat, rel in FEEDS
            ]
            if switches.set_on(switches.OFAC_RECENT_ACTIONS):
                tasks.append(poll_ofac(session, producer, dedup))
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    logger.error(f"{FEEDS[i][0] if i < len(FEEDS) else ofac_actions.SOURCE}: task error — {result}")
                else:
                    total_new += result
                
            await dedup.prune()
            elapsed = time.time() - t0

            logger.info(
                f"Cycle {cycle}: {total_new} new articles from {len(FEEDS)} feeds "
                f"in {elapsed:.1f}s — next poll in {POLL_INTERVAL}s"
            )
            await asyncio.sleep(POLL_INTERVAL)

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL  News Collector")
    logger.info(f"Feeds: {len(FEEDS)}  |  Poll interval: {POLL_INTERVAL}s")
    logger.info("=" * 60)
    producer = SentinelProducer(service_name="collector-news")
    await producer.start()

    redis_client = await get_redis()
    
    # §1.1 Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-news")
    await metrics.start(redis_client)
    hb_task = safe_create_task(start_heartbeat_task(
        redis_client, "collector-news", metadata=lambda: {"failing_feeds": failing_feeds(CONFLICT_FEED_STATUS)}))
    # Per-zone headlines, news volume and navigational warnings for the
    # conflict-zone monitor; see conflict.py.
    conflict_task = safe_create_task(run_conflict_monitor(redis_client), name="conflict-monitor")

    try:
        await collect(producer, redis_client)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        conflict_task.cancel()
        hb_task.cancel()
        await producer.close()
        
if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())