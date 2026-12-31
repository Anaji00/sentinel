import asyncio

from shared.utils.conflict_zones import region_zone_tags
import logging
import math
import os
import sys
from pathlib import Path
from typing import Optional
import json
from datetime import datetime, timezone

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

import warnings
warnings.filterwarnings("ignore", message=".*Failed to initialize NumPy.*")

from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("enrichment", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

from shared.utils.quiet_failures import swallowed, heartbeat_line as quiet_heartbeat_line
from shared.utils import switches
from shared.utils.price_alerts import as_dt
from shared.kafka import SentinelProducer, SentinelConsumer, Topics
from shared.models import RawEvent, NormalizedEvent, CrossDomainSignal, EventType
from shared.models.events import Entity, EntityType
from shared.utils.display_text import plain_headline
from shared.utils.regions import vessel_type_label
from shared.models.events import resolve_event_domain
from shared.utils.metrics import MetricsCollector
from shared.db import get_redis, get_timescale, get_neo4j
from shared.db.bootstrap import bootstrap_database
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.source_freshness import mark_sources_seen

from services.enrichment.anomaly_scorer import DynamicAnomalyScorer
from services.enrichment.db_writer import DBWriter
from shared.utils.source_details import keep_source_fields
from shared.utils.source_report import item_of, note_items
from services.enrichment.graph_writer import GraphWriter
from services.enrichment.entity_resolver import EntityResolver
from services.enrichment.gap_detector import VesselGapDetector
from services.enrichment.company_table_cache import company_table
from services.enrichment.item_failures import ItemFailure, gather_items

from shared.utils.tasks import safe_create_task
from shared.utils.dlq_payload import encode_dlq_payload, park
from shared.utils.status_keys import ML_MODEL_INVENTORY_KEY
from shared.utils.live_feed import worth_broadcasting
from shared.utils.discovery import company_names
from shared.utils.entity_resolution import load_aliases
from shared.utils.market_entities import name_index
from shared.utils.subject_tagging import add_subjects, stock_from_tags
from shared.utils import move_recap
from shared.utils import story_memory
from shared.utils import event_place
from shared.utils import peer_links
from shared.models.events import event_move_pct
from shared.utils.local_companies import HQ_KEY

# --- THE NEW ENRICHERS ---
from services.enrichment.enrichers.maritime import MaritimeEnricher
from services.enrichment.enrichers.aviation import AviationEnricher
from services.enrichment.enrichers.news import NewsEnricher
from services.enrichment.enrichers.tradfi import TradFiEnricher
from services.enrichment.enrichers.crypto import CryptoEnricher
from services.enrichment.enrichers.prediction import PredictionEnricher



def _is_cross_domain_signal(score: object) -> bool:
    """Whether an event is unusual enough to be offered to other domains. 0.5 is also the neutral score; it counts unless the switch is on."""
    if not isinstance(score, (int, float)) or not math.isfinite(score):
        return False
    return score > 0.5 if switches.set_on(switches.ENRICHMENT_SCORE_FIXES) else score >= 0.5


async def _attach_cross_domain_signals(events: list, redis_client):
    """
    Pre-computed cross-domain signal injection.
    Cache recent high-anomaly events in Redis by entity/region, and attach
    matching signals from OTHER domains to each NormalizedEvent before publishing.
    """
    if not redis_client or not events:
        return

    try:
        pipe = redis_client.raw.pipeline()
        for evt in events:
            if not isinstance(evt, NormalizedEvent):
                continue

            entity_id = evt.primary_entity.id if evt.primary_entity else None
            region = evt.region

            # Cache current high-anomaly event (TTL 4h)
            score_val = evt.anomaly_score
            is_high_anom = _is_cross_domain_signal(score_val)
            if is_high_anom:
                sig_data = json.dumps({
                    "event_id": str(evt.event_id),
                    "event_type": str(evt.type.value if hasattr(evt.type, "value") else evt.type),
                    # The event's domain, not its collector's name.
                    #
                    # This was `evt.source.split("_")[0]`, which yields "alpaca",
                    # "ripe", "finnhub" -- the ingesting collector, not any
                    # domain the platform reasons about. The cross-domain check
                    # below then compared two collector prefixes and called the
                    # result a domain boundary.
                    "domain": resolve_event_domain(evt),
                    "entity_id": entity_id or "unknown",
                    "entity_name": evt.primary_entity.name if evt.primary_entity else None,
                    "headline": evt.headline,
                    "anomaly_score": evt.anomaly_score,
                    "occurred_at": evt.occurred_at.isoformat() if evt.occurred_at else None,
                    "region": region,
                })
                if entity_id:
                    pipe.lpush(f"sentinel:recent_signals:entity:{entity_id.upper()}", sig_data)
                    pipe.ltrim(f"sentinel:recent_signals:entity:{entity_id.upper()}", 0, 9)
                    pipe.expire(f"sentinel:recent_signals:entity:{entity_id.upper()}", 14400)
                if region:
                    pipe.lpush(f"sentinel:recent_signals:region:{region.lower()}", sig_data)
                    pipe.ltrim(f"sentinel:recent_signals:region:{region.lower()}", 0, 9)
                    pipe.expire(f"sentinel:recent_signals:region:{region.lower()}", 14400)

            # Query existing cached signals from BOTH entity and region lists
            # so entity-bearing regional events (dark tankers in Hormuz, military
            # flights over Taiwan Strait) still receive regional cross-domain signals.
            if entity_id:
                pipe.lrange(f"sentinel:recent_signals:entity:{entity_id.upper()}", 0, 5)
            if region:
                pipe.lrange(f"sentinel:recent_signals:region:{region.lower()}", 0, 5)

        results = await pipe.execute()

        # Parse results and populate cross_domain_signals
        res_idx = 0
        for evt in events:
            if not isinstance(evt, NormalizedEvent):
                continue

            entity_id = evt.primary_entity.id if evt.primary_entity else None
            region = evt.region

            # Skip write pipeline commands indices
            score_val = evt.anomaly_score
            is_high_anom = _is_cross_domain_signal(score_val)
            if is_high_anom:
                if entity_id:
                    res_idx += 3
                if region:
                    res_idx += 3

            raw_signals = []
            if entity_id:
                raw_signals.extend(results[res_idx] if res_idx < len(results) else [])
                res_idx += 1
            if region:
                raw_signals.extend(results[res_idx] if res_idx < len(results) else [])
                res_idx += 1
            if raw_signals:
                current_domain = resolve_event_domain(evt)
                cross_signals = []
                seen_ids = set()
                for item in raw_signals:
                    try:
                        s = json.loads(item if isinstance(item, str) else item.decode("utf-8"))
                        sid = s.get("event_id")
                        if sid in seen_ids:
                            continue
                        if s.get("domain") != current_domain and sid != str(evt.event_id):
                            seen_ids.add(sid)
                            cross_signals.append(CrossDomainSignal(**s))
                    except Exception as _exc:
                        swallowed("enrichment._attach_cross_domain_signals", _exc)
                evt.cross_domain_signals = cross_signals[:3]
    except Exception as e:
        logger.debug(f"Cross-domain signal attachment warning: {e}")



# Display-text formatting. Extracted from the batch loop because it is cosmetic
# and must never be able to halt ingestion: SecurityData.severity/.vector/.product
# and FlightData.altitude_ft/.ground_speed_kts were referenced here but do not
# exist on those models, so the AttributeError escaped the batch loop and killed
# the enrichment service outright. Cyber events were produced by the tens of
# thousands and never reached the database. Out here it is unit-testable against
# the real models, so a renamed field fails in CI instead of in production.

def _cvss_severity(score: Optional[float]) -> str:
    """CVSS v3 qualitative band. SecurityData carries a score, not a label."""
    if score is None:
        return "UNSCORED"
    if score >= 9.0:
        return "CRITICAL"
    if score >= 7.0:
        return "HIGH"
    if score >= 4.0:
        return "MEDIUM"
    if score > 0.0:
        return "LOW"
    return "NONE"


def _m_to_ft(meters: Optional[float]) -> float:
    """Altitudes are stored SI (`*_m`); aviation reads in feet."""
    return (meters or 0.0) * 3.28084


def _ms_to_kts(ms: Optional[float]) -> float:
    """Velocities are stored SI (`*_ms`); aviation reads in knots."""
    return (ms or 0.0) * 1.94384


SUBJECT_NAMES_TTL_SEC = 3600
_subject_names: tuple = (float("-inf"), {})


async def _company_names(redis_client) -> dict:
    """{company name: ticker} from the SEC name table, read at most once an hour."""
    global _subject_names
    read_at, names = _subject_names
    now = asyncio.get_running_loop().time()
    if now - read_at > SUBJECT_NAMES_TTL_SEC:
        table = await company_table(redis_client)
        if table is not None:
            names = {name.lower(): ticker for name, ticker in table.names.items()}
            _subject_names = (now, names)
            return names
        aliases = await load_aliases(redis_client.raw)
        # About 0.1 s of work: off the loop that consumes events.
        names = await asyncio.to_thread(lambda: dict(name_index(company_names(aliases, set(aliases.values()))))) if aliases else names
        _subject_names = (now, names)
    return names


HOME_TICKERS_TTL_SEC = 3600
HOME_TICKERS_RETRY_SEC = 60
_home_tickers: tuple = (float("-inf"), frozenset())
# Off with EVENT_PLACE=0 (17 Dec 2026, N13 and N14).
EVENT_PLACE = os.getenv("EVENT_PLACE", "1") != "0"


async def _home_ticker_set(redis_client) -> frozenset:
    """Stocks with a US business address on file (the morning page's hash), read at most once an hour. A failed read is counted,
    the last set kept, and the read tried again a minute later: a failure at start-up has no last set to keep, and stamping it as
    a read left an hour of company events without a country (code review, 17 Dec 2026)."""
    global _home_tickers
    read_at, tickers = _home_tickers
    now = asyncio.get_running_loop().time()
    if now - read_at > HOME_TICKERS_TTL_SEC:
        try:
            keys = await redis_client.raw.hkeys(HQ_KEY)
            tickers = frozenset((k.decode() if isinstance(k, bytes) else str(k)).upper() for k in keys or [])
            _home_tickers = (now, tickers)
        except Exception as exc:
            swallowed("enrichment.home_tickers", exc, logger)
            _home_tickers = (now - HOME_TICKERS_TTL_SEC + HOME_TICKERS_RETRY_SEC, tickers)
    return tickers


# Off with PEER_TAGS=0 (17 Dec 2026; reports/Horizon crisis replays pre-registration - 17 Dec.md).
PEER_TAGS = os.getenv("PEER_TAGS", "1") != "0"
_peer_cache: dict = {}          # ticker -> (read at, peers or None)


def _peer_ticker(e: NormalizedEvent) -> Optional[str]:
    """The stock a single-stock price move is about, or None for any other event."""
    fd = getattr(e, "financial_data", None)
    ticker = (getattr(fd, "ticker", None) or getattr(getattr(e, "primary_entity", None), "id", None) or "") if fd else ""
    etype = getattr(getattr(e, "type", None), "value", getattr(e, "type", None))
    if not peer_links.wants_tags(str(etype), getattr(fd, "instrument_type", None), event_move_pct(e), ticker):
        return None
    return str(ticker).upper()


async def add_peer_tags(batch: list, redis_client) -> None:
    """`peer:` tags on each single-stock move from the stored peer list (shared/utils/peer_links.py). One MGET a batch for the
    tickers not read in the last 6 hours; a failed read is counted, nothing is cached, and the events go out without peer tags."""
    if not PEER_TAGS:
        return
    wanted = [(e, t) for e in batch if (t := _peer_ticker(e))]
    if not wanted:
        return
    now = asyncio.get_running_loop().time()
    stale = sorted({t for _, t in wanted if now - _peer_cache.get(t, (float("-inf"), None))[0] > peer_links.CACHE_TTL_SEC})
    if stale:
        try:
            values = await redis_client.raw.mget([peer_links.KEY.format(ticker=t) for t in stale])
        except Exception as exc:
            swallowed("enrichment.peer_tags", exc, logger)
            values = None
        if values is not None:
            for t, v in zip(stale, values):
                _peer_cache[t] = (now, peer_links.parse(v))
    for e, t in wanted:
        peers = _peer_cache.get(t, (0.0, None))[1]
        for tag in peer_links.tags(t, peers or ()):
            if tag not in e.tags:
                e.tags.append(tag)


def place_event(e: NormalizedEvent, home_tickers: frozenset) -> None:
    """A country for a company event from its stock's home address, or for a headline from its one country tag."""
    if not EVENT_PLACE or getattr(e, "country_code", None):
        return
    kind_of = str(getattr(e.type, "value", e.type))
    primary = e.primary_entity
    kind = getattr(primary, "type", None)
    code = (event_place.home_country(kind_of, getattr(kind, "value", kind), getattr(primary, "id", None), None, home_tickers)
            or event_place.country_from_tags(kind_of, e.tags, None))
    if code:
        e.country_code = code
        MetricsCollector.increment("enrichment_event_placed_total")


# A headline filed under its publisher, or under a name the reader could not resolve, takes the one stock it is tagged with
# (16 Dec 2026). Off with NEWS_STOCK_FROM_TAG=0. Pass marks: reports/Everyday coverage pre-registration - 16 Dec.md (E2, E4).
# How far back the story tracker looks, and the most rows read to refill it after a restart.
STORY_WINDOW_SQL = """
    SELECT event_id, source, source_reliability AS reliability, headline, summary, occurred_at, source_details->>'story_id' AS story_id,
           corroboration->>'confirmed_at' AS confirmed_at
    FROM events
    WHERE type IN ('headline', 'social_signal') AND occurred_at > NOW() - INTERVAL '6 hours' AND headline IS NOT NULL
    ORDER BY occurred_at DESC
    LIMIT 3000
"""


STORY_MEMORY_SQL = f"""
    SELECT event_id, headline, occurred_at, source_details->'story'->'memory'->>'thread_id' AS thread_id
    FROM events
    WHERE type IN ('headline', 'social_signal') AND occurred_at > NOW() - INTERVAL '{story_memory.DAYS} days' AND headline IS NOT NULL
    ORDER BY occurred_at DESC
    LIMIT {story_memory.MAX_HEADLINES}
"""


async def restore_stories(news: NewsEnricher, db) -> None:
    """Refills the story tracker and the longer story memory from the stored headlines, so a restart neither forgets first reports nor gives
    their copies new ids."""
    for name, sql, refill in (("tracker", STORY_WINDOW_SQL, "restore_stories"), ("memory", STORY_MEMORY_SQL, "restore_memory")):
        try:
            rows = await db.query(sql)
            for row in rows:
                row["occurred_at"] = as_dt(row["occurred_at"])  # TimescaleClient hands times back as ISO text
            logger.info("Story %s refilled from %d stored headlines.", name, await asyncio.to_thread(getattr(news, refill), rows[::-1]))
        except Exception as exc:
            swallowed(f"enrichment.restore_story_{name}", exc, logger)


NEWS_STOCK_FROM_TAG = os.getenv("NEWS_STOCK_FROM_TAG", "1") != "0"


def label_headline(e: NormalizedEvent, names: Optional[dict] = None) -> None:
    """Tags a recap headline `move_recap`, and refiles a publisher-filed headline, or a company read as a place, under its one tagged stock."""
    if str(getattr(e.type, "value", e.type)) != "headline":
        return
    if move_recap.is_recap(e.headline or "") and move_recap.TAG not in e.tags:
        e.tags.append(move_recap.TAG)
    if not NEWS_STOCK_FROM_TAG:
        return
    primary = e.primary_entity
    kind = getattr(primary, "type", None)
    ticker = stock_from_tags(getattr(primary, "id", None), getattr(kind, "value", kind), e.source, e.tags, names)
    if ticker:
        e.primary_entity = Entity(id=ticker, type=EntityType.COMPANY, name=ticker)
        MetricsCollector.increment("enrichment_headline_refiled_total")


def apply_display_text(e) -> None:
    """Fills in a human-readable headline and summary when either is missing."""
    ent_name = e.primary_entity.name if (e.primary_entity and e.primary_entity.name) else (e.primary_entity.id if e.primary_entity else str(e.type))
    e.headline = plain_headline(e.headline)

    # 1. Headline clarity enforcement
    if not e.headline or len(e.headline) < 5 or e.headline.startswith("UNKNOWN"):
        if e.financial_data and e.financial_data.ticker:
            fd = e.financial_data
            p_str = f" @ ${fd.underlying_price:.2f}" if fd.underlying_price else ""
            e.headline = f"{fd.ticker}{p_str}: market event"
        elif e.crypto_data and e.crypto_data.pair:
            cd = e.crypto_data
            e.headline = f"{cd.pair} @ ${(cd.price or 0.0):.2f}: crypto market event"
        elif e.prediction_market_data:
            pm = e.prediction_market_data
            e.headline = f"Prediction market: {pm.question or pm.ticker} ({pm.outcome})"
        elif e.vessel_data:
            vd = e.vessel_data
            e.headline = f"Ship position: {ent_name} (MMSI: {vd.mmsi}) in {e.region or 'International Waters'}"
        elif e.flight_data:
            fl = e.flight_data
            e.headline = f"Flight position: {fl.callsign or ent_name} (ICAO: {fl.icao24}) @ {_m_to_ft(fl.baro_altitude_m or fl.geo_altitude_m):,.0f}ft"
        elif e.security_data:
            sec = e.security_data
            e.headline = f"Security alert: {sec.cve_id or ent_name} ({_cvss_severity(sec.cvss_score)})"
        else:
            e.headline = f"{ent_name} ({e.source})"

    # 2. Executive summary clarity enforcement
    if not e.summary or len(e.summary) < 15:
        if e.financial_data and e.financial_data.ticker:
            fd = e.financial_data
            p_str = f" @ ${fd.underlying_price:.2f}" if fd.underlying_price else ""
            vol_str = f" Notional volume: ${fd.premium_usd/1e6:.2f}M across {(fd.volume or 0):,.0f} shares/contracts." if fd.premium_usd else ""
            e.summary = f"{fd.ticker}{p_str}.{vol_str} Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        elif e.crypto_data and e.crypto_data.pair:
            cd = e.crypto_data
            fr_str = f" Perpetual funding rate: {cd.funding_rate*100:.4f}%." if cd.funding_rate is not None else ""
            e.summary = f"{cd.pair} trading @ ${(cd.price or 0.0):.2f}.{fr_str} Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        elif e.prediction_market_data:
            pm = e.prediction_market_data
            pm_price = getattr(pm, "price_usd", 0.0) or getattr(pm, "price", 0.0)
            e.summary = f"Prediction market contract '{pm.question or pm.market_id}' ({pm.outcome}). Current price/probability: {(pm_price*100):.1f}%. Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        elif e.vessel_data:
            vd = e.vessel_data
            e.summary = f"Ship position for {vessel_type_label(vd.vessel_type)} '{ent_name}' (MMSI: {vd.mmsi}) in {e.region or 'International Waters'}. Speed: {vd.speed_knots or 0.0} knots, Heading: {vd.heading or 0}°. Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        elif e.flight_data:
            fl = e.flight_data
            e.summary = f"Flight position for aircraft {fl.callsign or ent_name} (ICAO: {fl.icao24}). Altitude: {_m_to_ft(fl.baro_altitude_m or fl.geo_altitude_m):,.0f} ft, Ground speed: {_ms_to_kts(fl.velocity_ms):,.0f} knots. Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        elif e.security_data:
            sec = e.security_data
            e.summary = f"Security disclosure for {sec.cve_id or ent_name}. Severity: {_cvss_severity(sec.cvss_score)}, Vector: {sec.exposure_type or 'Network'}. Target org: {sec.affected_org or 'Unknown'}. Anomaly score: {(e.anomaly_score or 0.0):.2f}."
        else:
            e.summary = f"Event for {ent_name}. Source: {e.source}. Anomaly score: {(e.anomaly_score or 0.0):.2f}. Region: {e.region or 'Global'}."


# How often the detectors' recent points are saved. A restart loses at most
# this much history, against the whole warm-up window it lost before.
DETECTOR_SAVE_INTERVAL_SEC = 300
# Wait before a partition is read again because the dead-letter topic refused a failed message.
DLQ_RETRY_BACKOFF_SEC = 5.0


async def _detector_state_loop(scorer):
    """Saves the detectors' recent points so a restart does not start them cold."""
    while True:
        await asyncio.sleep(DETECTOR_SAVE_INTERVAL_SEC)
        try:
            await scorer.save_detector_state()
            if getattr(scorer, "redis", None) and getattr(scorer.redis, "raw", None):
                inv = scorer.model_inventory()
                await scorer.redis.raw.set(
                    ML_MODEL_INVENTORY_KEY,
                    json.dumps({"domains": inv}, default=str),
                    ex=7200,
                )
        except Exception as exc:
            swallowed("enrichment.detector_state_save", exc, logger)


async def _heartbeat_loop(state: dict):
    """Periodic heartbeat for operational visibility."""
    while True:
        await asyncio.sleep(60)
        elapsed = state["elapsed"]()
        rate = state["processed"] / elapsed if elapsed > 0 else 0
        logger.info(
            f"⏱ HEARTBEAT | processed={state['processed']} "
            f"errors={state['errors']} rate={rate:.1f}/s "
            f"uptime={int(elapsed)}s{quiet_heartbeat_line()}"
        )

# Which index the volatility regime is measured from, in preference order.
#
# QQQ first because it carries the deepest bar history on this deployment --
# 530 bars with 342 distinct closes in a day, against SPY's 278 and 204.
VOLATILITY_INDEXES = ["QQQ", "SPY"]
VOLATILITY_INTERVAL_SEC = 900
VOLATILITY_LOOKBACK_BARS = 240


# How often the per-ticker standing is recomputed, and how far back it reads.
#
# Daily bars, so there is nothing to gain from running this faster than the
# bars change; the interval is short enough to pick up a newly watched ticker
# within the session rather than tomorrow.
TICKER_STATS_INTERVAL_SEC = 1800
# 220 sessions: enough for a 200-day average with margin for holidays, and
# `tradfi_bars` is retained for 400 days specifically so this is reachable.
TICKER_STATS_LOOKBACK_SESSIONS = 220


async def _ticker_stats_loop(timescale, redis_client) -> None:
    """Where each watched ticker stands, refreshed from its own daily bars.

    `moving_average_distances()` has returned sma_20/50/200, the distance to
    each and an alignment label for as long as it has existed, and was called
    from two request handlers that recomputed it and discarded the result. So a
    watchlist row could say "NVDA, added Tuesday" and nothing else, while the
    material for "+8.4% this week, 12% above its 50-day" sat in a table nobody
    joined to it.

    Scoped to the watchlist rather than the universe: about forty tickers at
    220 closes each, twice an hour, against a radar sweep that already costs
    11,631 symbols a minute. Widening this to the universe would be a different
    decision with a different cost, and should be taken on measurement.
    """
    from shared.utils.ticker_stats import compute_ticker_stats, write_ticker_stats
    from shared.utils.watchlists import WATCHED_EQUITIES_KEY

    await asyncio.sleep(90)
    while True:
        try:
            raw_members = await redis_client.raw.zrange(WATCHED_EQUITIES_KEY, 0, -1)
            tickers = [
                (m.decode() if isinstance(m, bytes) else str(m)).upper()
                for m in (raw_members or [])
            ]
            if not tickers:
                logger.debug("Ticker stats: the watchlist is empty; nothing to compute.")
            written = thin = 0
            for ticker in tickers:
                # Official consolidated closes first: the 1d aggregate buckets by
                # UTC day, so its close is the last after-hours print. It stays
                # the fallback for what has no daily bars (crypto, futures).
                rows = await timescale.query(
                    "SELECT close FROM daily_bars WHERE ticker = $1 "
                    "ORDER BY day DESC LIMIT $2",
                    ticker, TICKER_STATS_LOOKBACK_SESSIONS,
                ) or await timescale.query(
                    "SELECT close FROM tradfi_bars_1d WHERE ticker = $1 "
                    "ORDER BY bucket_time DESC LIMIT $2",
                    ticker, TICKER_STATS_LOOKBACK_SESSIONS,
                )
                # Oldest first, so the averages and the trailing windows run
                # forward in time.
                closes = [r["close"] for r in (rows or []) if r.get("close") is not None]
                stats = compute_ticker_stats(list(reversed(closes)))
                if stats is None:
                    # Too little history to say anything. Recorded as a count
                    # rather than written as zeros: a row of zeros reads as "at
                    # its average" to anyone who does not check `sessions`.
                    thin += 1
                    continue
                await write_ticker_stats(redis_client, ticker, stats)
                written += 1
            if tickers:
                logger.info(
                    "Ticker standing refreshed: %s of %s watched tickers (%s with "
                    "too little history).", written, len(tickers), thin,
                )
        except Exception as _exc:
            swallowed("enrichment.ticker_stats_loop", _exc, logger)
        await asyncio.sleep(TICKER_STATS_INTERVAL_SEC)


async def _volatility_loop(timescale, redis_client) -> None:
    """Publishes realised index volatility for the radar's thresholds.

    The radar scales its Z-score threshold by market volatility and read a key
    nothing wrote, so it resolved to a hardcoded 20.0 on every call and never
    scaled at all. VIX is not collected anywhere on this platform and the free
    tiers do not carry it, so this measures what the platform does record.

    Refusal is deliberate when the sample is thin: the radar falls back to the
    same constant it used before, which is no worse than the previous behaviour
    and is at least labelled as an assumption.
    """
    from shared.utils.volatility import REALISED_VOL_KEY, realised_volatility

    await asyncio.sleep(120)
    while True:
        try:
            measured = None
            for ticker in VOLATILITY_INDEXES:
                rows = await timescale.query(
                    "SELECT close FROM tradfi_bars WHERE ticker = $1 "
                    "ORDER BY time DESC LIMIT $2",
                    ticker, VOLATILITY_LOOKBACK_BARS,
                )
                closes = [r["close"] for r in (rows or []) if r.get("close") is not None]
                # Oldest first, so returns run forward in time.
                measured = realised_volatility(list(reversed(closes)), bar="1m")
                if measured is not None:
                    await redis_client.raw.set(REALISED_VOL_KEY, str(measured), ex=3600)
                    logger.info(
                        "Realised volatility from %s: %.2f%% annualised over %s bars.",
                        ticker, measured, len(closes),
                    )
                    break

            if measured is None:
                logger.info(
                    "Realised volatility not measurable from %s; the radar will "
                    "use its stated assumption rather than a measurement.",
                    ", ".join(VOLATILITY_INDEXES),
                )
        except Exception as e:
            logger.error(f"Volatility measurement failed: {e}")
        await asyncio.sleep(VOLATILITY_INTERVAL_SEC)


async def _reference_data_loop(redis_client, graph_writer):
    """Refreshes sector, industry and index membership daily.

    The function this calls has existed, complete and tested, with zero callers.
    The cost of that was quiet: `sector`, `industry` and `index_membership` are
    carried on every equity event and were null on all of them, so anything
    reading them saw an empty field rather than a missing feed.

    It matters more now that peers are derived. Shared sector or index is what
    corroborates a measured correlation -- two names that co-move *and* sit in
    the same index are a better contagion path than two that merely co-move --
    and with reference data absent, every peer edge was carrying the realised
    half of its evidence alone.

    Daily, offset past startup so it does not compete with the initial backfill
    for the same Finnhub rate limit.
    """
    from services.enrichment.ref_data import refresh_watchlist_reference_data

    await asyncio.sleep(300)
    while True:
        try:
            await refresh_watchlist_reference_data(redis_client, graph_writer=graph_writer)
        except Exception as e:
            logger.error(f"Reference data refresh failed: {e}")
        await asyncio.sleep(86400)


# A detector whose output never varies ranks nothing.
#
# Seven were found this way, each with a different cause: a category overwriting
# a measurement, an absolute threshold measuring the ocean, a TypeError killing
# the graph edge novelty depends on, a divisor saturating at five sigma, a
# baseline for events that have not happened, an EMA seeded with the very
# observation it was meant to judge. The only thing they shared was the symptom,
# and every one of them was invisible until somebody counted.
#
# So the system counts. This does not diagnose -- the causes have nothing in
# common and reading the arithmetic is still the work -- it only says which
# detector has stopped discriminating, which is the part nobody notices for
# months.
SCORE_DIVERSITY_INTERVAL_SEC = 3600
SCORE_DIVERSITY_WINDOW = "1 hour"

# Below this many events there is no expectation of variety; a detector that
# fired twice may honestly have two identical answers.
SCORE_DIVERSITY_MIN_EVENTS = 30

# A detector reporting no more than this many distinct scores has stopped
# ranking, whatever its volume. Three, because two values is a two-class
# classifier and three is a ladder -- both of which downstream percentiles and
# z-scores treat as a continuous measurement and cannot.
SCORE_DIVERSITY_MIN_DISTINCT = 3

# Above this volume, diversity is judged as a share rather than a count: a
# detector emitting 2,000 events an hour across eight values is as flat in
# practice as one emitting eighty across two.
SCORE_DIVERSITY_RATIO_MIN_EVENTS = 200
SCORE_DIVERSITY_MIN_RATIO = 0.02

# Event types whose score is legitimately constant. vessel_static is a
# registration record -- a name and a callsign are not an anomaly, and 0.000 is
# the correct answer every time.
SCORE_DIVERSITY_EXEMPT = {"vessel_static"}

# How many multiples of its own mean interarrival a detector may be silent
# before it is worth saying so.
#
# Learned per detector rather than set globally, for the reason source
# freshness already learns it per feed: an hourly poller quiet for 55 minutes
# is normal and a tick feed quiet for the same 55 minutes is dead, and one
# threshold cannot express both. Measured across this deployment's types, the
# ordinary spread is 0.4x to 4x; 8x is comfortably outside it.
DETECTOR_SILENCE_MULTIPLE = float(os.getenv("DETECTOR_SILENCE_MULTIPLE", "8"))

# Below this rate over the baseline window there is no cadence to be late
# against, and the arithmetic would be noise.
DETECTOR_SILENCE_MIN_RATE_PER_HOUR = 0.5

# A detector silent for less than this is never reported, whatever the multiple.
#
# The multiple alone is wrong at high rates. flight_position runs at 892/hour,
# so its mean gap is four seconds and an ordinary four-minute pause -- a poll
# cycle, a batch -- is fifty-nine times its cadence. Reporting that is how a
# monitor becomes noise. Both conditions have to hold: unusual for this
# detector, and long enough in absolute terms to be worth a human's attention.
DETECTOR_SILENCE_MIN_MINUTES = 15.0

# Detectors whose silence is a fact about the world rather than the pipeline.
# Equities do not trade overnight, and reporting the closing bell as a fault
# every night is how a monitor teaches its reader to skip it.
DETECTOR_SILENCE_MARKET_HOURS_TYPES = {
    "equity_block", "options_flow", "earnings_report", "earnings_surprise",
    "market_anomaly", "insider_trade", "filing", "thirteen_f",
}

# Domains whose markets do not close, so no session can excuse their silence.
# The exemption above is keyed on event type, and `market_anomaly` is emitted by
# both the crypto candle path and the equity candle path -- which is precisely
# the case `AMBIGUOUS_EVENT_TYPES` exists to record. The type says what was
# observed; only the domain says whether the market was open.
DETECTOR_SILENCE_CONTINUOUS_DOMAINS = {"crypto", "prediction"}


async def _report_silent_detectors(timescale) -> None:
    """Names detectors silent well beyond their own cadence.

    Deliberately reports rather than diagnoses, for the same reason the
    diversity check does: the causes share nothing -- an upstream feed, a
    filter that now rejects everything, a parser raising into a handler, a
    market that closed -- so a guess would be wrong most of the time and would
    be read as an answer.
    """
    rows = await timescale.query(
        """
        SELECT type,
               -- Grouped by domain as well as type, because the overnight
               -- exemption below cannot be decided from a type alone.
               -- MARKET_ANOMALY is emitted by the crypto candle path and the
               -- equity candle path both, and the platform already records that
               -- as the one type no type-level table can classify
               -- (AMBIGUOUS_EVENT_TYPES names it). Grouping by type alone
               -- collapsed a 24/7 crypto detector and a 09:30-16:00 equity
               -- detector into one row, and the exemption then excused the
               -- crypto one for up to eleven hours a night.
               CASE
                   WHEN crypto_data IS NOT NULL THEN 'crypto'
                   WHEN prediction_market_data IS NOT NULL THEN 'prediction'
                   WHEN vessel_data IS NOT NULL THEN 'maritime'
                   WHEN flight_data IS NOT NULL THEN 'aviation'
                   WHEN security_data IS NOT NULL THEN 'cyber'
                   WHEN financial_data IS NOT NULL THEN 'tradfi'
                   ELSE 'news'
               END AS domain,
               COUNT(*)::float / 168.0 AS per_hour,
               EXTRACT(EPOCH FROM (NOW() - MAX(occurred_at))) / 60.0 AS minutes_silent
        FROM events
        WHERE occurred_at > NOW() - INTERVAL '7 days'
        GROUP BY type, domain
        """
    )
    if not rows:
        return

    # `current_session`, because `is_market_open` does not exist.
    #
    # The first version of this imported that name and let a broad `except`
    # default to "open" -- so the import would have failed on every call, the
    # exemption below would never have applied, and every equity detector would
    # have been reported silent all night. An import error swallowed into a
    # plausible default is the shape this audit keeps finding; it is only not
    # in the catalogue because it was caught before it ran.
    market_open = True
    try:
        from shared.utils.market_session import Session, current_session

        market_open = current_session() in (
            Session.PRE_MARKET, Session.REGULAR, Session.AFTER_HOURS, Session.ALWAYS_OPEN
        )
    except Exception as e:
        # Unknown session: assume open, so a tradfi detector that has genuinely
        # died is still reported rather than excused by a failed lookup.
        swallowed("enrichment.detector_silence.session_lookup", e, logger)
        market_open = True

    late = []
    for r in rows:
        etype = str(r.get("type") or "")
        rate = float(r.get("per_hour") or 0.0)
        silent_min = float(r.get("minutes_silent") or 0.0)
        if rate < DETECTOR_SILENCE_MIN_RATE_PER_HOUR:
            continue
        edomain = str(r.get("domain") or "")
        # The closing bell excuses a detector that follows the bell. It does not
        # excuse one whose market never closes: crypto and prediction markets
        # trade continuously, and a crypto candle detector dying at 02:00 UTC
        # stayed invisible until the US open because MARKET_ANOMALY was on the
        # exempt list and nothing asked which domain emitted it.
        if (
            not market_open
            and etype in DETECTOR_SILENCE_MARKET_HOURS_TYPES
            and edomain not in DETECTOR_SILENCE_CONTINUOUS_DOMAINS
        ):
            continue
        if silent_min < DETECTOR_SILENCE_MIN_MINUTES:
            continue
        expected_gap_min = 60.0 / rate
        multiple = silent_min / expected_gap_min
        if multiple >= DETECTOR_SILENCE_MULTIPLE:
            late.append((etype, rate, silent_min, multiple))

    for etype, rate, silent_min, multiple in sorted(late, key=lambda x: -x[3]):
        logger.warning(
            "Detector %s has been silent %.0f minutes against its own %.2f/hour "
            "cadence -- %.1fx the gap it usually leaves. A detector that stops "
            "firing looks exactly like a quiet world; this is the platform "
            "saying which one it cannot tell apart.",
            etype, silent_min, rate, multiple,
        )
    if not late:
        logger.info(
            "Detector cadence: %s type(s) checked, none silent beyond %.0fx its own rate.",
            len(rows), DETECTOR_SILENCE_MULTIPLE,
        )


async def _report_score_health(timescale, redis_client=None) -> None:
    """Per feed (type and source), over 24 hours: scores piled on one value, tied at the top or outside 0 to 1
    (shared/utils/score_health.py). The type-level check below cannot see these: one flat feed hides inside a varied type."""
    from shared.utils.score_health import check_all, checked_feeds_from, save_score_health
    try:
        rows = await timescale.query(
            "SELECT type, source, round(anomaly_score::numeric, 3)::float AS s, count(*) AS k FROM events "
            "WHERE occurred_at > NOW() - INTERVAL '24 hours' AND created_at > NOW() - INTERVAL '24 hours' "
            "AND anomaly_score IS NOT NULL GROUP BY 1, 2, 3") or []
        tuples = [(r["type"], r["source"], r["s"], r["k"]) for r in rows]
        found = check_all(tuples)
        checked_feeds = checked_feeds_from(tuples)
    except Exception as exc:
        swallowed("enrichment.score_health", exc, logger)
        return
    if redis_client is not None:
        try:
            await save_score_health(redis_client, found, checked_feeds=checked_feeds)
        except Exception as exc:
            swallowed("enrichment.score_health.save", exc, logger)
    new = [f for f in found if not f["known"]]
    for f in new:
        logger.warning("Score health: %s / %s cannot rank over %s events in 24 hours: %s.",
                       f["type"], f["source"], f["events"], "; ".join(f["problems"]))
    logger.info("Score health: %s new problem feed(s), %s known.", len(new), len(found) - len(new))


async def _score_diversity_loop(timescale, redis_client=None) -> None:
    """Reports detectors whose anomaly score has stopped varying."""
    await asyncio.sleep(600)
    while True:
        try:
            rows = await timescale.query(
                f"""
                SELECT type,
                       COUNT(*)                                  AS n,
                       COUNT(DISTINCT ROUND(anomaly_score::numeric, 3)) AS distinct_scores
                FROM events
                WHERE occurred_at > NOW() - INTERVAL '{SCORE_DIVERSITY_WINDOW}'
                GROUP BY type
                HAVING COUNT(*) >= {SCORE_DIVERSITY_MIN_EVENTS}
                """
            )
            # `<= 1` was the test, and it caught nothing that was actually flat.
            #
            # A detector that has stopped varying reports one value; a detector
            # that never varied by more than a step reports two or three, and
            # every flat detector in this deployment is the second kind --
            # bgp_anomaly runs 2,723 events a day at 114/hour with two distinct
            # scores and passed this check on every sweep. This file's own
            # account of that detector says it: two values over seven thousand
            # events is a classifier with two classes, and every threshold and
            # percentile computed against it is arithmetic on a constant.
            #
            # The bound is now proportional. A handful of distinct values across
            # hundreds of events is flat whatever the absolute count, and a
            # detector with genuinely few events is left alone by the volume
            # floor above rather than by a second guess here.
            flat = []
            for r in (rows or []):
                if str(r.get("type")) in SCORE_DIVERSITY_EXEMPT:
                    continue
                n = int(r.get("n") or 0)
                distinct = int(r.get("distinct_scores") or 0)
                if distinct <= SCORE_DIVERSITY_MIN_DISTINCT:
                    flat.append(r)
                elif n >= SCORE_DIVERSITY_RATIO_MIN_EVENTS and (distinct / n) < SCORE_DIVERSITY_MIN_RATIO:
                    flat.append(r)
            for row in flat:
                logger.warning(
                    "Detector %s emitted %s events in the last %s and %s distinct "
                    "score(s). A detector whose output barely varies ranks nothing; "
                    "the cause is never the same twice, so read its arithmetic.",
                    row.get("type"), row.get("n"), SCORE_DIVERSITY_WINDOW,
                    row.get("distinct_scores"),
                )
            if not flat:
                logger.info(
                    "Score diversity: %s detector(s) checked, none flat.",
                    len(rows or []),
                )

            # A detector that has stopped firing is absent, not flat.
            #
            # The query above is `GROUP BY type ... HAVING COUNT(*) >= N` over
            # the window, so a detector emitting nothing produces no row at all
            # -- it is not among the "N detectors checked, none flat", it is
            # simply not there. The component built to notice a detector going
            # wrong could not notice the one failure mode that produces no
            # output, which is the cheapest failure mode there is.
            #
            # Measured when this was added: `prediction_market_trade` had run
            # at 1.45/hour for a week and been silent for nine hours -- thirteen
            # times its own mean interarrival -- and every sweep had reported
            # all clear.
            await _report_silent_detectors(timescale)
            await _report_score_health(timescale, redis_client)
        except Exception as e:
            logger.error(f"Score diversity check failed: {e}")
        await asyncio.sleep(SCORE_DIVERSITY_INTERVAL_SEC)


async def _ofac_sync_loop():
    """Syncs OFAC sanctions list on startup then every 24 hours.
    
    Downloads real Treasury SDN & ALT CSV lists from treasury.gov and updates Aho-Corasick automaton.
    """
    from services.enrichment.ofac_sync import sync_once
    from shared.utils.sanctions import fetch_and_sync_ofac_sdn_list

    while True:
        logger.info("Starting OFAC sanctions sync from US Treasury SDN list...")
        try:
            current = await sync_once()
        except Exception as e:
            swallowed("enrichment.ofac_sync_loop", e, logger)
            current = False
        if not current:
            try:
                await fetch_and_sync_ofac_sdn_list()
            except Exception as e:
                swallowed("enrichment.ofac_sync_fallback", e, logger)
        # A failure tries again within the hour rather than leaving the list a day older.
        await asyncio.sleep(86_400 if current else 3_600)

# Tags that exempt an event from the fan-out floor, whatever it scored.
#
# A sanctions match on a $15 transfer is still a sanctions match; the platform's
# own OFAC path is a floor rather than a lift for exactly this reason.
FANOUT_EXEMPT_TAGS = frozenset({
    "sanctioned", "suspect_wallet", "watched_wallet_transfer",
    "emergency", "squawk", "dark_vessel", "token_supply_event",
})


# Position fixes that carry no finding.
#
# Measured on 3 October: vessel and aircraft positions were 82% of every event
# the platform stored and fanned out, at a mean anomaly of 0.05, and no vessel or
# aircraft node has ever had an edge to a company. The cascade engine already
# discards positions under 0.30 on arrival. They still run through the enrichers,
# which keep `vessel:last_seen` / `aircraft:last_seen` (what the gap detectors
# read) and the vessel position tables current; what they no longer do is take a
# row in `events` and a seat in ten agent inboxes. A position that scores, or
# carries a categorical tag, still does both.
ROUTINE_POSITION_TYPES = frozenset({"vessel_position", "flight_position", "vessel_static"})
ROUTINE_POSITION_FLOOR = 0.30
ROUTINE_POSITION_EXEMPT_TAGS = frozenset({"sanctions_risk"})


# Producer score models (shared/utils/score_calibration.py), refit daily by the
# grader and read here at most every ten minutes.
_CALIBRATION_TTL_SEC = 600
_CALIBRATION_CACHE: dict = {"at": 0.0, "models": {}}


async def _anomaly_calibration(redis_client) -> dict:
    import time as _time
    from shared.utils.score_calibration import ANOMALY_CALIBRATION_KEY
    if _time.time() - _CALIBRATION_CACHE["at"] < _CALIBRATION_TTL_SEC:
        return _CALIBRATION_CACHE["models"]
    models: dict = {}
    try:
        blob = await getattr(redis_client, "raw", redis_client).get(ANOMALY_CALIBRATION_KEY)
        if blob:
            models = json.loads(blob if isinstance(blob, str) else blob.decode("utf-8")).get("producers") or {}
    except Exception as exc:
        swallowed("enrichment.anomaly_calibration", exc, logger)
    _CALIBRATION_CACHE.update(at=_time.time(), models=models)
    return models


def _apply_calibration(event, models: dict) -> None:
    """The event's calibrated probability onto its breakdown, and its score
    held below the high band when its producer's scores carry no information."""
    from shared.models.events import AnomalyBreakdown, ScoreAdjustment
    from shared.utils import score_calibration as scal
    etype = getattr(event.type, "value", event.type)
    model = models.get(scal.producer_key(str(etype), str(event.source)))
    if not model or event.anomaly_score is None:
        return
    p, lift = scal.calibrate(model, float(event.anomaly_score))
    if event.anomaly_breakdown is None:
        event.anomaly_breakdown = AnomalyBreakdown(composite_score=float(event.anomaly_score))
    event.anomaly_breakdown.calibrated_p_big_move = p
    event.anomaly_breakdown.calibrated_lift = lift
    new = scal.capped(float(event.anomaly_score), model)
    if new < event.anomaly_score:
        event.score_adjustments.append(ScoreAdjustment(reason="uninformative_producer_cap",
                                                       delta=round(new - float(event.anomaly_score), 6)))
        event.anomaly_score = new


def _is_routine_position(event) -> bool:
    """A position fix with nothing to say: below the floor and untagged."""
    etype = getattr(getattr(event, "type", None), "value", getattr(event, "type", None))
    if etype not in ROUTINE_POSITION_TYPES:
        return False
    try:
        score = float(getattr(event, "anomaly_score", 0.0) or 0.0)
    except (TypeError, ValueError):
        return False
    if score >= ROUTINE_POSITION_FLOOR:
        return False
    tags = set(getattr(event, "tags", None) or [])
    return not (tags & (FANOUT_EXEMPT_TAGS | ROUTINE_POSITION_EXEMPT_TAGS))


def _is_below_fanout_floor(event) -> bool:
    """Whether an event is one the scorer already judged to carry nothing."""
    try:
        score = float(getattr(event, "anomaly_score", 0.0) or 0.0)
    except (TypeError, ValueError):
        return False
    if score > 0.0:
        return False
    tags = set(getattr(event, "tags", None) or [])
    return not (tags & FANOUT_EXEMPT_TAGS)


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL  Enrichment Service (Multi-Domain Edition)")
    logger.info("=" * 60)

    await bootstrap_database()  # Ensure DB schema is ready before processing

    timescale = await get_timescale()
    redis     = await get_redis()
    safe_create_task(_ofac_sync_loop(), name="ofac-sync")
    safe_create_task(
        _volatility_loop(timescale, redis), name="realised-volatility"
    )
    safe_create_task(
        _ticker_stats_loop(timescale, redis), name="ticker-standing"
    )
    safe_create_task(
        _score_diversity_loop(timescale, redis), name="score-diversity"
    )
    
    # Wait for databases to come online
    producer = SentinelProducer(service_name="enrichment")
    dlq = SentinelProducer(service_name="enrichment-dlq")
    await producer.start()
    # Started, like every other producer.
    #
    # This was constructed and never started, and SentinelProducer.send raises
    # RuntimeError("Cannot send: SentinelProducer is not started.") when it is
    # not -- so every dead-letter write in this service raised. The failures
    # were collected into pending_dlq_tasks and gathered with
    # return_exceptions=True, which turned each RuntimeError into a value
    # nobody inspected: a malformed event was dropped, the DLQ recorded
    # nothing, and the batch reported success. The shutdown path already called
    # dlq.close(), which is what made the omission look deliberate.
    await dlq.start()
    neo4j = await get_neo4j()
    scorer = DynamicAnomalyScorer(redis, neo4j_client=neo4j)
    # Before the consumer starts, so nothing inserts while the replay runs.
    try:
        restored = await scorer.restore_detector_state()
        if restored:
            logger.info(
                "Warmed %d detector(s) from saved state: %d points replayed.",
                len(restored), sum(restored.values()),
            )
    except Exception as exc:
        swallowed("enrichment.detector_state_restore", exc, logger)
    detector_state_task = safe_create_task(
        _detector_state_loop(scorer), name="detector-state-save"
    )
    db = DBWriter(timescale)
    graph = GraphWriter(producer)
    safe_create_task(
        _reference_data_loop(redis, graph), name="reference-data-refresh"
    )
    resolver = EntityResolver(redis, neo4j, producer=producer)

# STRICT DEPENDENCY INJECTION ALIGNMENT: (scorer, redis, graph, [resolver])
    maritime = MaritimeEnricher(scorer, redis, graph, resolver)
    aviation = AviationEnricher(scorer, redis, graph, resolver)
    news = NewsEnricher(scorer, redis, graph)
    tradfi = TradFiEnricher(scorer, redis, graph, db=timescale)
    crypto = CryptoEnricher(scorer, redis, graph)
    prediction = PredictionEnricher(scorer, redis, graph)
    
    enrichers_tuple = (maritime, aviation, news, tradfi, crypto, prediction)
    await restore_stories(news, timescale)

    consumer = SentinelConsumer(
        topics=[
            Topics.RAW_MARITIME, Topics.RAW_AVIATION, Topics.RAW_NEWS, 
            Topics.RAW_SOCIAL, Topics.RAW_FILINGS,
            Topics.RAW_TRADFI, Topics.RAW_CRYPTO, Topics.RAW_PREDICTION, 
            Topics.RAW_RADAR
        ],
        group_id="enrichment-service",
    )
    await consumer.start()

    gap = VesselGapDetector(producer, scorer, db, redis)
    gap_task = safe_create_task(gap.run(), name="vessel-gap-detector")

    import time as _time
    _start_time = _time.monotonic()
    processed = 0
    errors = 0
    _fanout_skipped = 0
    _routine_positions_held = 0
    heartbeat_state = {
        "processed": 0,
        "errors": 0,
        "elapsed": lambda: _time.monotonic() - _start_time,
    }
    heartbeat_task = safe_create_task(_heartbeat_loop(heartbeat_state), name="enrichment-heartbeat")

    # Published to Redis so the gateway's /metrics can see them.
    #
    # bind_redis() is what moves a process-local counter into the cross-process
    # aggregate the /metrics endpoint sums. Only the collectors, the agents and
    # the reasoning engine were calling it, so every counter this service keeps
    # -- scoring failures, uninitialised detectors, quote-cache and
    # open-interest baseline errors -- incremented into a dict that was never
    # read by anything and was discarded on restart. Each of those is a signal
    # that a detector has stopped working correctly, which is precisely the
    # class of failure that is silent without a counter.
    try:
        from shared.utils.metrics import bind_redis
        await bind_redis(redis, service_name=os.getenv("SENTINEL_SERVICE", "enrichment"))
    except Exception as e:
        logger.debug("Metrics binding skipped: %s", e)

    # §1.1 Universal heartbeat — shared telemetry for data-health dashboard
    hb_shared_task = safe_create_task(start_heartbeat_task(redis, "enrichment"))

    logger.info("Enrichment Pipeline LIVE. Listening for raw telemetry...")
    
    try:
        while True:
            batches = await consumer.get_batch(timeout_ms=1000)
            if not batches:
                continue

            for tp, messages in batches.items():
                batch_to_write = []
                arrived = []
                
                # ── 1. ASYNC CONCURRENT ENRICHMENT ───────────────────────────
                topic_to_enricher = {
                    Topics.RAW_MARITIME: enrichers_tuple[0],
                    Topics.RAW_AVIATION: enrichers_tuple[1],
                    Topics.RAW_NEWS: enrichers_tuple[2],
                    Topics.RAW_SOCIAL: enrichers_tuple[2],
                    Topics.RAW_FILINGS: enrichers_tuple[3],
                    Topics.RAW_TRADFI: enrichers_tuple[3],
                    Topics.RAW_CRYPTO: enrichers_tuple[4],
                    Topics.RAW_PREDICTION: enrichers_tuple[5],
                    Topics.RAW_RADAR: enrichers_tuple[3]
                }
                
                # Group raw events by topic
                raw_events_by_topic = {}
                pending_dlq_tasks = []
                for msg in messages:
                    try:
                        raw_data = json.loads(msg.value.decode('utf-8'))
                        if isinstance(raw_data, dict) and not raw_data.get("source"):
                            raw_data["source"] = msg.topic.split(".")[-1] if "." in msg.topic else msg.topic
                        raw_event = RawEvent(**raw_data)
                        raw_events_by_topic.setdefault(msg.topic, []).append(raw_event)
                    except Exception as e:
                        logger.error(f"POISON PILL / Invalid RawEvent dropped: {e}", exc_info=True)
                        pending_dlq_tasks.append(park(dlq, Topics.DLQ, {"error": f"Invalid RawEvent: {e}", "topic": msg.topic, "raw": encode_dlq_payload(msg.value)}))
                
                # Each task carries the topic and events it belongs to.
                #
                # enrich_tasks was appended to only when an enricher existed and
                # the results were then zipped against the *unfiltered*
                # raw_events_by_topic.items(). One topic without a registered
                # enricher offset everything after it, so a batch failure was
                # logged against the wrong topic and the wrong raw events were
                # written to the dead-letter queue.
                enrich_tasks = []
                for topic, raw_events in raw_events_by_topic.items():
                    enricher = topic_to_enricher.get(topic)
                    if not enricher:
                        # Said out loud rather than skipped. A topic arriving
                        # here with no enricher is a routing gap, and silently
                        # dropping it is how one goes unnoticed.
                        logger.warning(
                            "No enricher registered for topic %s; %s raw event(s) not enriched.",
                            topic, len(raw_events),
                        )
                        MetricsCollector.increment("enrichment_unrouted_topic_total")
                        continue
                    if hasattr(enricher, "enrich_batch"):
                        enrich_tasks.append((topic, raw_events, enricher.enrich_batch(raw_events)))
                    else:
                        # Fallback if enrich_batch is not implemented
                        async def _fallback_batch(e_batch, e_inst=enricher):
                            return await gather_items([(e, e_inst.enrich(e)) for e in e_batch])
                        enrich_tasks.append((topic, raw_events, _fallback_batch(raw_events)))

                # Execute all batches simultaneously 
                results = await asyncio.gather(
                    *(t for _, _, t in enrich_tasks), return_exceptions=True
                )
                
                # ── 2. ASYNC CONCURRENT PRODUCER DISPATCH & ERROR ROUTING ──
                produce_tasks = []
                for batch_result, (topic, raw_events, _) in zip(results, enrich_tasks):
                    if isinstance(batch_result, Exception):
                        logger.error(f"Batch enrichment failed for topic {topic}: {batch_result}", exc_info=batch_result)
                        for re in raw_events:
                            pending_dlq_tasks.append(
                                park(
                                    dlq, Topics.DLQ,
                                    {
                                        "error": f"Batch enrichment error: {batch_result}",
                                        "topic": topic,
                                        "raw": re.model_dump()
                                    }
                                )
                            )
                    elif isinstance(batch_result, list):
                        def _flatten(items):
                            flat = []
                            for item in items:
                                if isinstance(item, list):
                                    flat.extend(_flatten(item))
                                elif item is not None:
                                    flat.append(item)
                            return flat

                        vessel_positions_to_write = []
                        flat_events = _flatten(batch_result)
                        # The source's own readings, matched to the event each message became (30 Nov 2026: they ended at enrichment).
                        payload_of = {str(m.event_id): m for m in raw_events}
                        calibration = await _anomaly_calibration(redis)
                        for enriched in flat_events:
                            if isinstance(enriched, NormalizedEvent):
                                _apply_calibration(enriched, calibration)
                                if (came_from := payload_of.get(str(enriched.event_id))) is not None:
                                    enriched.source_fields = keep_source_fields(came_from.source, came_from.raw_payload)
                                    arrived.append(item_of(came_from.source, came_from.raw_payload, came_from.occurred_at, came_from.collected_at,
                                                           datetime.now(timezone.utc)))
                                batch_to_write.append(enriched)
                                if (
                                    enriched.vessel_data
                                    and getattr(enriched.vessel_data, 'mmsi', None)
                                    and enriched.type != EventType.VESSEL_STATIC
                                    and enriched.latitude is not None
                                    and enriched.longitude is not None
                                    and math.isfinite(enriched.latitude)
                                    and math.isfinite(enriched.longitude)
                                    and -90.0 <= enriched.latitude <= 90.0
                                    and -180.0 <= enriched.longitude <= 180.0
                                ):
                                    vd = enriched.vessel_data
                                    vessel_positions_to_write.append((
                                        vd.mmsi,
                                        enriched.occurred_at,
                                        enriched.latitude,
                                        enriched.longitude,
                                        getattr(vd, 'speed_knots', 0.0) or 0.0,
                                        getattr(vd, 'heading', 0) or 0,
                                        getattr(vd, 'nav_status', 'underway') or 'underway'
                                    ))
                            elif isinstance(enriched, Exception):
                                logger.error(f"Enrichment item failed for topic {topic}: {enriched}", exc_info=enriched)
                                # The event itself, so it can be replayed. Only an enricher that reports a failure without its event leaves the
                                # batch's ids as all there is to park.
                                failed_raw = enriched.raw if isinstance(enriched, ItemFailure) else raw_events[0] if len(raw_events) == 1 else None
                                raw_info = (
                                    failed_raw.model_dump()
                                    if failed_raw is not None
                                    else {"topic": topic, "batch_event_ids": [str(re.event_id) for re in raw_events]}
                                )
                                pending_dlq_tasks.append(
                                    park(
                                        dlq, Topics.DLQ,
                                        {
                                            "error": f"Item enrichment error: {enriched}",
                                            "topic": topic,
                                            "raw": raw_info,
                                        }
                                    )
                                )
                        if vessel_positions_to_write:
                            try:
                                await db.write_vessel_positions_batch(vessel_positions_to_write)
                            except Exception as vessel_err:
                                # Counted, and no reason to read the batch again: the next report supersedes a position, and a row the
                                # table refuses would stall the partition for good.
                                swallowed("enrichment.vessel_positions", vessel_err, logger, detail=str(len(vessel_positions_to_write)))

                batch_success = True

                # Await all pending DLQ sends before proceeding
                if pending_dlq_tasks:
                    pending_res = await asyncio.gather(*pending_dlq_tasks, return_exceptions=True)
                    for r in pending_res:
                        if isinstance(r, Exception):
                            swallowed("enrichment.dlq_send", r, logger)
                            batch_success = False  # Gate offset commit on DLQ delivery success
                if not batch_success:
                    # Before anything is stored or published, so reading the partition again sends nothing twice.
                    consumer.rewind({tp: messages})
                    await asyncio.sleep(DLQ_RETRY_BACKOFF_SEC)
                    continue

                # Routine positions stop here, after the enrichers ran and the
                # vessel tables were written above. See ROUTINE_POSITION_TYPES.
                if batch_to_write:
                    kept = [e for e in batch_to_write if not _is_routine_position(e)]
                    held = len(batch_to_write) - len(kept)
                    if held:
                        before = _routine_positions_held
                        _routine_positions_held += held
                        batch_to_write = kept
                        if before // 20000 != _routine_positions_held // 20000 or before == 0:
                            logger.info(
                                "Held %s routine position fix(es) out of events and the "
                                "agent fan-out; last_seen and the vessel tables are current.",
                                _routine_positions_held,
                            )

                # Pre-computed cross-domain signal injection pass & payload summary enrichment
                if batch_to_write:
                    subject_names = await _company_names(redis)
                    home_tickers = await _home_ticker_set(redis)
                    await add_peer_tags(batch_to_write, redis)

                    # Ensure 100% of payloads carry rich human-readable headlines & executive summaries
                    for e in batch_to_write:
                        # Observations inside a conflict zone carry its tag, so
                        # a dark tanker in the Persian Gulf and a headline about
                        # Hormuz share `zone:gulf_hormuz` and can be joined.
                        for ztag in region_zone_tags(getattr(e, "region", None)):
                            if ztag not in e.tags:
                                e.tags.append(ztag)
                        add_subjects(e, subject_names)
                        try:
                            label_headline(e, subject_names)
                        except Exception as exc:
                            swallowed("enrichment.label_headline", exc, logger)
                        try:
                            place_event(e, home_tickers)
                        except Exception as exc:
                            swallowed("enrichment.place_event", exc, logger)
                    await _attach_cross_domain_signals(batch_to_write, redis)
                    for e in batch_to_write:
                        try:
                            apply_display_text(e)
                        except Exception as exc:  # cosmetics must not stop the pipeline
                            MetricsCollector.increment("pipeline_errors_total:display_text")
                            logger.warning(
                                "Display-text formatting failed for event %s: %s",
                                getattr(e, "event_id", "?"), exc,
                            )

                # ── 3. FAULT-TOLERANT DB WRITES ──────────────────────────────
                # Persist before publish: nothing below is fanned out unless this batch reached the database.
                stored = not batch_to_write
                if batch_to_write:
                    for attempt in range(3):
                        try:
                            # FIX: write_events_batch is async — call it directly,
                            # not via run_in_executor (which is for sync functions).
                            await db.write_events_batch(batch_to_write)

                            # When a feed goes quiet, make the silence legible.
                            #
                            # The platform knew whether a *collector* was alive
                            # and nothing about whether its feed still produced.
                            # Ten sources went an hour without an event during
                            # this audit and the only way to tell a dead feed
                            # from a slow one was to read the poller's source.
                            # One hash write per batch, against each source's
                            # own learned cadence.
                            safe_create_task(
                                mark_sources_seen(
                                    redis, {e.source for e in batch_to_write if e.source}
                                ),
                                name="source-freshness",
                            )
                            # For the daily source report: how late each item came, and whose time it carries.
                            safe_create_task(note_items(redis, arrived), name="source-report-items")

                            # The live feed is published once, in the produce
                            # loop above.
                            #
                            # There were two publishers on sentinel:events:live
                            # -- one per event during fan-out and this one over
                            # the whole batch after the database write -- both
                            # gated on the same worth_broadcasting rule. Every
                            # event a subscriber cared about therefore arrived
                            # twice, and any UI counting them counted double.
                            # The comment here even noted the risk of two sites
                            # drifting apart without noticing that they were
                            # both firing.
                            #
                            # The surviving publisher is the earlier one: it
                            # runs per event with the event in hand, so it does
                            # not need to re-serialise the batch, and it is the
                            # one the fan-out floor already filters.
                            stored = True
                            break # Success
                        except Exception as write_err:
                            if attempt == 2: 
                                errors += len(batch_to_write)
                                heartbeat_state["errors"] = errors
                                logger.error(f"FATAL DB WRITE ERROR: {write_err}. Routing batch to DLQ to prevent data loss.", exc_info=True)
                                # Send the failed DB batch with full payload to DLQ rather than crashing the service
                                dlq_tasks = [
                                    park(
                                        dlq, Topics.DLQ,
                                        {
                                            "error": f"DB_WRITE_FAILED: {write_err}",
                                            "topic": Topics.ENRICHED_EVENTS,
                                            "raw": e.model_dump()
                                        }
                                    )
                                    for e in batch_to_write
                                ]
                                dlq_res = await asyncio.gather(*dlq_tasks, return_exceptions=True)
                                for dr in dlq_res:
                                    if isinstance(dr, Exception):
                                        swallowed("enrichment.db_write_dlq_send", dr, logger)
                                        batch_success = False   # only then: a batch the DLQ holds is handled, and reading it again would park it twice
                            else:
                                await asyncio.sleep(2 ** attempt) 

                # Stories a later outlet has now also reported, brought up to date in their rows. Not published again: the agents would read
                # each one twice, and what reads the count (signal attribution) reads the row.
                if stored and hasattr(enrichers_tuple[2], "take_corroboration_updates"):
                    supported = enrichers_tuple[2].take_corroboration_updates()
                    if supported:
                        try:
                            await db.write_corroboration(supported)
                        except Exception as exc:
                            swallowed("enrichment.corroboration_update", exc, logger, detail=str(len(supported)))

                # A batch that could not be stored went to the dead-letter queue above, whole; replaying it publishes it then.
                for enriched in (batch_to_write if stored else []):
                    # An event the scorer has already judged worthless does not
                    # take the fan-out.
                    #
                    # Measured live on 4 September: 6,969 of 17,506 events in
                    # thirty minutes scored exactly 0.000, and 6,534 of those
                    # were sub-$10k crypto transfers. The dust-scoring repair
                    # earlier in this audit was right that a $15 stablecoin
                    # movement scores zero -- but it changed only the number.
                    # Each one was still published to ENRICHED_EVENTS and
                    # delivered into ten agent inboxes, which is two fifths of
                    # the platform's whole message volume spent distributing a
                    # verdict of "nothing".
                    #
                    # It is still written to Timescale above and still fully
                    # queryable; what it stops doing is costing what a finding
                    # costs. Anything with a categorical reason to be seen --
                    # sanctions, a watchlist, an emergency -- carries a tag and
                    # is exempt, because those are facts about the subject
                    # rather than judgements about magnitude.
                    if _is_below_fanout_floor(enriched):
                        _fanout_skipped += 1
                        if _fanout_skipped % 20000 == 1:
                            logger.info(
                                "Held %s zero-scored event(s) out of the agent fan-out. "
                                "They remain queryable in Timescale.", _fanout_skipped,
                            )
                        continue

                    entity_key = enriched.primary_entity.id if (enriched.primary_entity and enriched.primary_entity.id) else "unknown"
                    # The event travels with its own task.
                    #
                    # These were appended to a bare list and later zipped
                    # against batch_to_write, which this loop skips events from
                    # -- 6,969 of 17,506 in a measured thirty minutes. After the
                    # first skip the two lists were offset, so a produce failure
                    # was reported against whichever event happened to sit at
                    # that index and the DLQ recorded the wrong payload.
                    produce_tasks.append((
                        enriched,
                        producer.send(
                            Topics.ENRICHED_EVENTS,
                            enriched.model_dump(),
                            key=entity_key,
                        ),
                    ))
                    try:
                        live_dict = enriched.model_dump(mode="json")
                        live_dict["event_id"] = str(enriched.event_id)
                        # The enricher already said whether this is worth
                        # anyone's attention; this reads that verdict rather
                        # than broadcasting everything and letting a person
                        # filter a $6 transfer out by eye.
                        if worth_broadcasting(live_dict):
                            safe_create_task(redis.raw.publish("sentinel:events:live", json.dumps(live_dict)), name="live-feed-pub")
                    except Exception as pub_err:
                        logger.debug(f"Redis live feed publish bypass: {pub_err}")

                if produce_tasks:
                    produced_events = [ev for ev, _ in produce_tasks]
                    produce_results = await asyncio.gather(
                        *(t for _, t in produce_tasks), return_exceptions=True
                    )
                    failed_produce_dlq_tasks = []
                    successful_produces = 0
                    for enriched, produce_res in zip(produced_events, produce_results):
                        if isinstance(produce_res, Exception):
                            logger.error(
                                f"Kafka produce to {Topics.ENRICHED_EVENTS} failed for event {enriched.event_id}: {produce_res}",
                                exc_info=produce_res,
                            )
                            errors += 1
                            failed_produce_dlq_tasks.append(
                                park(
                                    dlq, Topics.DLQ,
                                    {
                                        "error": f"KAFKA_PRODUCE_FAILED: {produce_res}",
                                        "topic": Topics.ENRICHED_EVENTS,
                                        "raw": enriched.model_dump(),
                                    },
                                )
                            )
                        else:
                            successful_produces += 1

                    if failed_produce_dlq_tasks:
                        dlq_res = await asyncio.gather(*failed_produce_dlq_tasks, return_exceptions=True)
                        for r in dlq_res:
                            if isinstance(r, Exception):
                                swallowed("enrichment.produce_dlq_send", r, logger)
                                batch_success = False

                    processed += successful_produces
                    heartbeat_state["processed"] = processed
                    heartbeat_state["errors"] = errors
                    if processed % 250 == 0:
                        logger.info(f"Processed {processed} successfully")

                # ── 4. COMMIT ────────────────────────────────────────────────
                #
                # This partition only.
                #
                # A bare consumer.commit() commits every assigned partition,
                # and it runs inside the `for tp, messages` loop above -- so
                # succeeding on one partition committed the offsets of every
                # other partition in the same poll, including ones whose batch
                # had failed and been routed to the DLQ, and ones not yet
                # processed at all. Those messages were never redelivered.
                #
                # The offset committed is the last message read plus one, which
                # is the next offset to consume.
                if batch_success and messages:
                    try:
                        await consumer.commit({tp: messages[-1].offset + 1})
                    except (TypeError, AttributeError) as api_err:
                        # Not a rebalance. A signature or attribute error here
                        # is a programming fault and must not be absorbed by a
                        # handler written for transient broker conditions: the
                        # previous message said "rebalance or timeout" for a
                        # TypeError, and the service processed 9,085 events
                        # while committing none of them at a healthy-looking
                        # 4.2/s.
                        logger.error(
                            "Commit call is wrong for %s: %s. Offsets are NOT advancing.",
                            tp, api_err, exc_info=True,
                        )
                        MetricsCollector.increment("pipeline_errors_total:commit_api")
                        raise
                    except Exception as commit_err:
                        logger.warning(
                            "Commit skipped for %s (rebalance or timeout): %s", tp, commit_err
                        )
                elif not batch_success and messages:
                    consumer.rewind({tp: messages})
                    await asyncio.sleep(DLQ_RETRY_BACKOFF_SEC)
                
    except asyncio.CancelledError:
        logger.info("Shutdown signal received. Closing consumer...")
    except Exception as e:
        logger.critical(f"Fatal error in main loop: {e}", exc_info=True)
    finally:
        heartbeat_task.cancel()
        hb_shared_task.cancel()
        gap_task.cancel()
        detector_state_task.cancel()
        try:
            await scorer.save_detector_state()
        except Exception as exc:
            swallowed("enrichment.detector_state_save", exc, logger, variant="shutdown")
        try:
            await asyncio.gather(gap_task, heartbeat_task, return_exceptions=True)
        except asyncio.CancelledError:
            pass
        logger.info(f"Final — processed: {processed}  errors: {errors}")

        await producer.close()
        await dlq.close()
        await consumer.close()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())