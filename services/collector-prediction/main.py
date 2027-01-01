"""
services/collector-prediction/main.py

ENTERPRISE PREDICTION MARKET COLLECTOR
======================================
Ingests Polymarket and Kalshi.
Stateless Mode: Pipes raw volume and trades directly to Kafka.
Anomaly scoring (Whales/EMA) is handled downstream by the Enrichment service.
"""

import asyncio
import aiohttp
import json
import logging
import math
from typing import Optional
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import websockets
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.collector_metrics import parser_skip
from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import swallowed
from shared.utils.logging import setup_sentinel_logging

# Credential redaction rides on the shared handler.
#
# This called logging.basicConfig(), which installs a plain StreamHandler
# with no RedactingFilter -- so any credential appearing in an exception
# message reached stdout in clear. asyncpg and aioredis raise connection
# errors whose text embeds the full DSN, password included, and this
# service connects to both.
logger = setup_sentinel_logging("collector.prediction", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

KALSHI_BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"

# Kalshi's market schema moved under this poller: "open" became "active",
# the integer `volume` became the fixed-point string `volume_fp`, and
# `expiration_ts` became `expiration_time`. Every market failed the old status
# check, and the feed published nothing for at least thirty days without
# raising an error. Both spellings are read.
KALSHI_LIVE_STATUSES = frozenset({"open", "active"})
# Economic series, polled by name: their prices are the market's consensus for
# the releases this platform trades around (Fed, CPI, PCE, claims, payrolls,
# unemployment, GDP, recession, index and crude levels). The first page of all
# markets is multivariate sports parlays, which is what `limit=1000` returned.
KALSHI_SERIES = [x.strip() for x in os.getenv(
    "KALSHI_SERIES",
    "KXFED,KXFEDDECISION,KXCPI,KXCPIYOY,KXPCEHEAD,KXJOBLESSCLAIMS,KXPAYROLLS,KXU3,"
    "KXGDP,KXNBERRECESSQ,KXRECSSNBER,KXINXY,KXNASDAQ100Y,KXWTI,"
    "KXMEXCUBOIL,KXSTATE51",
).split(",") if x.strip()]
# A series of which only one market is ours: of "the 51st state" only Cuba's, the rest are Greenland, Guam and the like.
KALSHI_ONLY = {"KXSTATE51": "-CU"}
KALSHI_PER_SERIES = 8           # most-traded live markets kept per series
KALSHI_POLL_SEC = 300
KALSHI_REQUEST_SPACING_SEC = 0.25


def _kalshi_num(value) -> float:
    try:
        v = float(value)
        return v if (v == v and abs(v) != float("inf")) else 0.0
    except (TypeError, ValueError):
        return 0.0


def kalshi_volume(market: dict) -> float:
    v = market.get("volume_fp")
    return _kalshi_num(v if v is not None else market.get("volume"))


def kalshi_expiry(market: dict):
    return market.get("expiration_ts") or market.get("expiration_time")


def kalshi_live_markets(markets: list, now: datetime) -> list:
    """Live, traded, unexpired single markets, most-traded first."""
    out = []
    for market in markets or []:
        if market.get("status") not in KALSHI_LIVE_STATUSES:
            continue
        if market.get("mve_collection_ticker") or str(market.get("ticker") or "").startswith("KXMVE"):
            continue
        exp = kalshi_expiry(market)
        if exp:
            try:
                if datetime.fromisoformat(str(exp).replace("Z", "+00:00")) < now:
                    continue
            except ValueError as exc:
                # An unreadable expiry keeps the market: volume still decides.
                swallowed("collector_prediction.kalshi_expiry", exc, logger, detail=str(exp)[:40])
        if kalshi_volume(market) <= 0:
            continue
        out.append(market)
    out.sort(key=kalshi_volume, reverse=True)
    return out


def extract_settled_outcome(source: str, market: dict):
    """Extract (market_id, outcome_int) for a settled Kalshi or Polymarket market,
    or None if the market is not unambiguously settled (1 = YES, 0 = NO)."""
    if not isinstance(market, dict):
        return None
    src = str(source or "").strip().lower()
    if src == "kalshi":
        status = str(market.get("status") or "").strip().lower()
        result = str(market.get("result") or "").strip().lower()
        ticker = str(market.get("ticker") or "").strip()
        if status in ("settled", "finalized", "closed") and result in ("yes", "no") and ticker:
            return ticker, (1 if result == "yes" else 0)
        return None
    if src == "polymarket":
        if not (market.get("closed") or str(market.get("umaResolutionStatus") or "").strip().lower() == "resolved"):
            return None
        slug = str(market.get("slug") or market.get("id") or "").strip()
        if not slug:
            return None
        names = [str(n).strip().lower() for n in _json_list(market.get("outcomes"))]
        prices = _json_list(market.get("outcomePrices"))
        if len(names) == 2 and len(prices) == 2 and set(names) == {"yes", "no"}:
            try:
                p_yes = float(prices[names.index("yes")])
                p_no = float(prices[names.index("no")])
            except (TypeError, ValueError):
                return None
            if p_yes >= 0.99 and p_no <= 0.01:
                return slug, 1
            if p_no >= 0.99 and p_yes <= 0.01:
                return slug, 0
        return None
    return None


async def sync_settled_outcomes(redis_client, source: str, markets: list) -> int:
    """Resolve any tracked MarketCalibrationTracker forecasts whose underlying
    Kalshi or Polymarket contract has settled. Returns count of newly resolved forecasts."""
    if redis_client is None or not markets:
        return 0
    from services.reasoning.market_calibration import MarketCalibrationTracker

    tracker = MarketCalibrationTracker(redis_client=redis_client)
    resolved_count = 0
    for m in markets:
        settled = extract_settled_outcome(source, m)
        if not settled:
            continue
        market_id, outcome = settled
        res = await tracker.resolve(market_id, outcome)
        if res is not None:
            resolved_count += 1
    return resolved_count

SETTLE_INTERVAL_SEC = 3600
SETTLE_LOOKUPS_PER_PASS = 50
GAMMA_URL = "https://gamma-api.polymarket.com"


def settled_forecast_outcome(predicted: str, markets: list) -> Optional[int]:
    """1 or 0 for a forecast on the named outcome, or None while it is unsettled.

    `markets` is the one market the forecast is on, or every leg of its event: a
    leg is matched by its choice name and settled by that leg's yes/no."""
    target = predicted.strip().lower()
    for m in markets:
        if not isinstance(m, dict):
            continue
        names = [str(n).strip().lower() for n in _json_list(m.get("outcomes"))]
        prices = _json_list(m.get("outcomePrices"))
        if not (m.get("closed") or str(m.get("umaResolutionStatus") or "").lower() == "resolved") or len(names) != len(prices):
            continue
        try:
            winner = next((n for n, p in zip(names, prices) if float(p) >= 0.99), None)
        except (TypeError, ValueError):
            parser_skip("collector-prediction", "settled_price")
            continue
        if winner is None:
            continue
        choice = str(m.get("groupItemTitle") or "").strip().lower()
        if len(markets) > 1:
            if choice == target:
                return 1 if winner == "yes" else 0
        elif target in names:
            return 1 if winner == target else 0
    return None


async def _gamma_markets(session: aiohttp.ClientSession, slug: str) -> list:
    """The settled market with this slug, else every market of the event with it. Raises on a failed request."""
    timeout = aiohttp.ClientTimeout(total=15)
    # closed=true: the endpoint leaves settled markets out by default.
    async with session.get(f"{GAMMA_URL}/markets", params={"slug": slug, "closed": "true"}, timeout=timeout) as resp:
        resp.raise_for_status()
        found = await resp.json()
    if found:
        return found
    async with session.get(f"{GAMMA_URL}/events", params={"slug": slug}, timeout=timeout) as resp:
        resp.raise_for_status()
        events = await resp.json()
    return (events[0].get("markets") or []) if events else []


async def settle_pending_forecasts(redis_client, session: aiohttp.ClientSession) -> int:
    """Grade stored "slug:outcome" (Polymarket) and bare ticker (Kalshi) forecasts whose market has settled."""
    from services.reasoning.market_calibration import FORECAST_KEY, MarketCalibrationTracker

    tracker = MarketCalibrationTracker(redis_client=redis_client)
    raw = getattr(redis_client, "raw", redis_client)
    pending_poly: dict = {}
    pending_kalshi: list = []
    for fid in await raw.hkeys(FORECAST_KEY) or []:
        fid = fid.decode() if isinstance(fid, bytes) else str(fid)
        slug, sep, outcome = fid.partition(":")
        if sep:
            pending_poly.setdefault(slug, []).append((fid, outcome))
        elif fid.strip():
            pending_kalshi.append(fid.strip())

    targets = [("poly", s) for s in pending_poly] + [("kalshi", t) for t in pending_kalshi]
    graded = 0
    # Random so that markets still open cannot hold the first places every pass.
    for kind, key in random.sample(targets, min(len(targets), SETTLE_LOOKUPS_PER_PASS)):
        if kind == "poly":
            try:
                markets = await _gamma_markets(session, key)
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                swallowed("collector_prediction.settle", exc, logger, detail=key)
                continue
            for fid, outcome in pending_poly[key]:
                value = settled_forecast_outcome(outcome, markets)
                if value is not None and await tracker.resolve(fid, value) is not None:
                    graded += 1
        else:
            try:
                async with session.get(
                    f"{KALSHI_BASE_URL}/markets/{key}",
                    timeout=aiohttp.ClientTimeout(total=15),
                ) as resp:
                    if resp.status != 200:
                        continue
                    body = await resp.json()
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                swallowed("collector_prediction.settle_kalshi", exc, logger, detail=key)
                continue
            market_obj = body.get("market") if isinstance(body, dict) and isinstance(body.get("market"), dict) else body
            settled = extract_settled_outcome("kalshi", market_obj)
            if settled is not None:
                _mid, value = settled
                if await tracker.resolve(key, value) is not None:
                    graded += 1
        await asyncio.sleep(KALSHI_REQUEST_SPACING_SEC)
    return graded


async def poll_settlements(redis_client) -> None:
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                graded = await settle_pending_forecasts(redis_client, session)
                if graded:
                    logger.info("Graded %d settled market forecasts", graded)
            except Exception as exc:
                swallowed("collector_prediction.settle_pass", exc, logger)
            await asyncio.sleep(SETTLE_INTERVAL_SEC)


# Outcome names that mean "this market is a straight yes/no bet". Anything else
# is a named outcome in a field of several, where forcing a yes/no reading
# invents a probability for a question nobody asked.
_BINARY_YES = frozenset({"yes", "y", "true"})
_BINARY_NO = frozenset({"no", "n", "false"})


def _json_list(value) -> list:
    """Gamma returns these as JSON-encoded strings, not arrays."""
    if isinstance(value, list):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError, ValueError):
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _price_map(names: list, prices: list) -> dict:
    """Outcome name -> probability, for the legs the API priced.

    Returned empty rather than partially guessed when the two arrays disagree in
    length: a misaligned name/price pairing is worse than no distribution, since
    it reads as authoritative.
    """
    if not names or len(names) != len(prices):
        return {}
    out = {}
    for name, price in zip(names, prices):
        try:
            out[str(name)] = round(float(price), 4)
        except (TypeError, ValueError):
            parser_skip("collector-prediction", "price_map")
            continue
    return out


def market_volume(market: dict) -> Optional[float]:
    """Gamma's lifetime volume of one market (a number in volumeNum, text in volume), or None when it gives none."""
    for key in ("volumeNum", "volume"):
        value = _kalshi_num(market.get(key))
        if value > 0:
            return value
    return None


def _pair_markets_with_events(data: list, queried_slug: str) -> list:
    """Each market paired with the event it belongs to.

    The /markets endpoint answers with a flat list even when every row is one
    leg of the same question -- 20 rows came back for the 2028 nomination, one
    per candidate, with no event wrapper. Grouping is therefore done on each
    market's own nested `events[0]`, which carries the real title
    ("Democratic Presidential Nominee 2028") rather than being inferred from the
    shape of the response.
    """
    pairs = []
    flat = []
    for item in data:
        if not isinstance(item, dict):
            continue
        if "markets" in item and isinstance(item["markets"], list):
            for market in item["markets"]:
                if isinstance(market, dict):
                    pairs.append((market, item))
        else:
            flat.append(item)

    groups = {}
    for market in flat:
        events = market.get("events")
        event = events[0] if isinstance(events, list) and events and isinstance(events[0], dict) else {}
        key = event.get("slug") or queried_slug
        if key not in groups:
            groups[key] = {
                "title": event.get("title") or "",
                "slug": key,
                "markets": [],
            }
        groups[key]["markets"].append(market)

    for group in groups.values():
        for market in group["markets"]:
            pairs.append((market, group))
    return pairs


def _choice_context(market: dict, parent_event) -> dict:
    """The multi-choice field this market is one leg of, if it is one.

    Polymarket prices "who wins" as one yes/no market per candidate. Each leg is
    a real binary bet and stays one; what was missing is that the legs belong to
    a single question. Without the parent, three markets in one nomination race
    look like three unrelated coin flips -- which is exactly how they were being
    stored.
    """
    siblings = (parent_event or {}).get("markets") or []
    choice_name = market.get("groupItemTitle") or None

    # One market under an event is not a field of choices.
    if len(siblings) < 2:
        return {
            "choice_name": choice_name,
            "choice_space": [],
            "choice_prices": {},
            "event_title": (parent_event or {}).get("title") or "",
            "event_slug": (parent_event or {}).get("slug") or "",
            "is_multi_choice": False,
        }

    space, prices = [], {}
    for sib in siblings:
        title = sib.get("groupItemTitle")
        if not title:
            continue
        space.append(str(title))
        # The leg's own p(yes) is that choice's probability within the field.
        leg = _json_list(sib.get("outcomePrices"))
        names = _json_list(sib.get("outcomes"))
        pair = _price_map(names, leg)
        for key, value in pair.items():
            if key.strip().lower() in _BINARY_YES:
                prices[str(title)] = value
                break

    return {
        "choice_name": choice_name,
        "choice_space": space,
        "choice_prices": prices,
        "event_title": (parent_event or {}).get("title") or "",
        "event_slug": (parent_event or {}).get("slug") or "",
        "is_multi_choice": len(space) >= 2,
    }


def _is_binary_market(outcome_names: list) -> bool:
    """True only for a genuine two-sided yes/no market."""
    if len(outcome_names) != 2:
        return False
    lowered = {str(n).strip().lower() for n in outcome_names}
    return bool(lowered & _BINARY_YES) and bool(lowered & _BINARY_NO)

# ── POLYMARKET STREAM ─────────────────────────────────────────────────────────        

# The vocabulary and the predicate both live in shared/, because this set is
# written by the enrichment service and pruned here. Two filters over one
# Redis set is how `will-wti-dip-to-90-in-september-2026` came to be added on
# every enriched event and removed on every sweep.
from shared.utils import followed_markets
from shared.utils.bet_orders import OrderJoiner
from shared.utils.prediction_markets import belongs_to_slug, followed_on, is_relevant_market as _is_relevant_market, order_watch_list, sweep_keeps

# How many questions this collector will track at once. Each costs a Gamma
# request per sync cycle.
MAX_WATCHED_SLUGS = 60


def subscribe_frame(assets: list, first: bool) -> dict:
    """The market channel's first message names the channel; one that adds tokens to an open connection names the operation instead."""
    return {"assets_ids": assets, "type": "market"} if first else {"assets_ids": assets, "operation": "subscribe"}


async def keep_alive(ws, subscribed_once: asyncio.Event, every: float = 10.0) -> None:
    """The channel expects a text PING about every ten seconds, and refuses one sent before the first subscription ("invalid subscription
    payload", live 29 Nov 2026), so nothing is sent until that has gone."""
    await subscribed_once.wait()
    while True:
        await asyncio.sleep(every)
        await ws.send("PING")


ORDER_CHECK_SEC = 2


async def send_orders(producer: SentinelProducer, orders: OrderJoiner) -> None:
    """Sends each big order once its trades have stopped. They are sent whatever BIG_BETS_JOINED says: enrichment reads the switch, so it cannot be on
    in one service and off in the other. An order still open when the service stops is lost; its trades are not."""
    while True:
        await asyncio.sleep(ORDER_CHECK_SEC)
        for order in orders.due(datetime.now(timezone.utc)):
            try:
                event = RawEvent(source="polymarket", occurred_at=order.last, raw_payload=order.as_payload())
                await producer.send(Topics.RAW_PREDICTION, event.model_dump(), key="polymarket")
            except Exception as exc:
                swallowed("collector_prediction.send_order", exc, logger)


async def stream_polymarket(producer: SentinelProducer, redis_client):
    url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    redis_key = "sentinel:polymarket:watched_slugs"
    id_to_label = {}
    # Structured view of the same tokens. The label is a display string and
    # cannot answer "how many outcomes does this market have", which is the
    # question that decides whether yes/no is even meaningful.
    id_to_meta = {}
    orders = OrderJoiner()
    safe_create_task(send_orders(producer, orders))

    async def update_subscriptions(ws, session, subscribed_once: asyncio.Event):
        base_url = "https://gamma-api.polymarket.com/markets"
        markets_url = "https://gamma-api.polymarket.com/markets?active=true&closed=false&order=volume&ascending=false&limit=100"
        # What THIS connection has asked for. The token maps outlive a connection, and deciding "new" from them meant a reconnect asked only
        # for tokens never seen before: 120 on the first connection, 2 to 6 on later ones (live log, 29 Nov 2026).
        subscribed: set = set()

        # What earlier passes followed, at once: the passes below look up 60 markets each and took two hours to get back there.
        try:
            followed, gone = followed_markets.read_back(await redis_client.raw.hgetall(followed_markets.KEY) or {}, time.time())
            for token_id, row in followed.items():
                id_to_label.setdefault(token_id, row["label"])
                id_to_meta.setdefault(token_id, row["meta"])
            for part in followed_markets.frames(list(followed)):
                await ws.send(json.dumps(subscribe_frame(part, first=not subscribed)))
                subscribed.update(part)
                subscribed_once.set()
            logger.info("Polymarket: following %d outcome tokens again from before.", len(followed))
            if gone:
                await redis_client.raw.hdel(followed_markets.KEY, *gone)
        except Exception as exc:
            swallowed("collector_prediction.followed_again", exc, logger)

        while True:
            dynamic_slugs = []
            looked_up: dict = {}
            try:
                # 1. Fetch manual slugs from Redis
                raw_slugs = await redis_client.raw.smembers(redis_key)
                stored_slugs = [s.decode() if isinstance(s, bytes) else s for s in raw_slugs] if raw_slugs else []

                # The filter is applied to what is stored, not only to what is
                # swept.
                #
                # `_is_relevant_market` reads the slug among its fields, so it
                # answers for a stored slug exactly as it does for a live
                # market -- and measured against the live set it rejected 501
                # of 609, 82%. The collector filtered each sweep, logged that
                # it kept 11 of 100, and then polled sixty slugs drawn from the
                # whole unfiltered set: the verdict was computed and discarded.
                # What it actually tracked was week-old football fixtures,
                # esports and daily temperature questions, while
                # `iran-charges-hormuz-fees-by-september-30` sat in the same
                # set and was polled only by luck.
                irrelevant = [x for x in stored_slugs if not _is_relevant_market({"slug": x})]
                watched_slugs = [x for x in stored_slugs if _is_relevant_market({"slug": x})]

                # Pruned, not merely skipped. `sadd` never removes, so the set
                # grows forever and every read pays for it; leaving them in
                # place would mean re-filtering the same 501 on every cycle.
                if irrelevant:
                    try:
                        await redis_client.raw.srem(redis_key, *irrelevant)
                        logger.info(
                            "Polymarket watch list: pruned %d off-domain slug(s) of %d "
                            "stored. They were being polled despite this collector's own "
                            "filter rejecting them.",
                            len(irrelevant), len(stored_slugs),
                        )
                    except Exception as e:
                        logger.warning("Could not prune the Polymarket watch list: %s", e)
                
                # 2. Fetch dynamic active slugs from Polymarket
                try:
                    # Gamma serves at most 100 markets a request whatever `limit` says (limit=300 returned 100), so the volume-ranked
                    # sweep is read in four pages of 100: only 16 relevant markets were in the first page.
                    async with session.get(markets_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            for offset in (100, 200, 300):
                                if not isinstance(data, list) or len(data) < offset:
                                    break
                                async with session.get(f"{markets_url}&offset={offset}", timeout=aiohttp.ClientTimeout(total=10)) as more:
                                    page = await more.json() if more.status == 200 else []
                                if not isinstance(page, list) or not page:
                                    break
                                data = data + page
                            # Filtered by subject, not only by volume.
                            #
                            # The request above orders by volume descending and
                            # takes 100, and Polymarket's volume leaders are
                            # sports and celebrity questions. Measured on the
                            # live stream: of 50 consecutive prediction events,
                            # 3 carried anything a financial or geopolitical
                            # domain could use. The other 47 occupied the
                            # collector, the enricher, the embedding store and
                            # the correlation candidate pool with the outcome of
                            # football matches.
                            #
                            # Volume still decides ordering -- a liquid market is
                            # a better-priced one -- but relevance decides
                            # membership. Slugs a person put in Redis by hand are
                            # never filtered: an explicit human choice outranks
                            # this heuristic.
                            # In the order the sweep returned them (volume, highest first): sorted() threw that order
                            # away and the cap then kept arbitrary markets over liquid ones.
                            dynamic_slugs = list(dict.fromkeys(
                                m.get("slug") for m in data
                                if m.get("slug") and sweep_keeps(m)
                            ))
                            skipped = sum(
                                1 for m in data
                                if m.get("slug") and not sweep_keeps(m)
                            )
                            if skipped:
                                logger.info(
                                    "Polymarket sweep: kept %d of %d markets; %d were "
                                    "off-domain (sports, entertainment, novelty).",
                                    len(dynamic_slugs), len(dynamic_slugs) + skipped, skipped,
                                )
                            
                            # Add dynamic slugs to Redis for visibility to other services
                            if dynamic_slugs:
                                await redis_client.raw.sadd(redis_key, *dynamic_slugs)
                                watched_slugs.extend([s for s in dynamic_slugs if s not in watched_slugs])
                        else:
                            body = await resp.text()
                            logger.error(f"Polymarket dynamic market lookup returned status {resp.status}: {body[:200]}")
                except Exception as e:
                    logger.error(f"Failed to fetch dynamic slugs from Polymarket: {e!r}")
                
                # Fallback if both Redis and API are empty
                if not watched_slugs:
                    watched_slugs = ["us-x-iran-permanent-peace-deal-by"]
                
                # Markets named by hand keep their places whatever the sweep returned.
                named = followed_on(datetime.now(timezone.utc).date())
                watched_slugs = [x for x in watched_slugs if x not in named]
                places = MAX_WATCHED_SLUGS - len(named)

                # Bounded. `sadd` never removes, so this set only ever grew --
                # every question that was briefly popular stayed subscribed
                # forever, and each one costs a Gamma request per sync cycle.
                if len(watched_slugs) > places:
                    # The current sweep's relevant markets lead in volume order, then the other stored slugs in a stable order
                    # (shared/utils/prediction_markets.order_watch_list).
                    in_sweep = sum(1 for x in dynamic_slugs if x in set(watched_slugs))
                    logger.info(
                        "Polymarket watch list at %d relevant slugs, above the %d ceiling; keeping the %d the current sweep returned "
                        "(volume order), then %d more in a stable order.",
                        len(watched_slugs), places, min(in_sweep, places), max(0, places - in_sweep),
                    )
                    watched_slugs = order_watch_list(dynamic_slugs, watched_slugs, places)
                watched_slugs = named + watched_slugs

                logger.info(f"Heartbeat | Polymarket sync. Tracked slugs ({len(watched_slugs)}): {watched_slugs}")
                new_assets = []

                dead_slugs = []
                for slug in watched_slugs:
                    try:
                        # `slug=` filters /markets; `event_slug=` is ignored there and returned Gamma's default 20 markets for every
                        # slug, which were then labelled with the queried one. A slug that is an event, not a market, is read from
                        # /events; one that answers nothing on both is closed and is dropped from the set below.
                        url = f"{base_url}?slug={slug}"
                        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                if isinstance(data, list) and not data:
                                    async with session.get(f"https://gamma-api.polymarket.com/events?slug={slug}", timeout=aiohttp.ClientTimeout(total=10)) as ev:
                                        events_answered = ev.status == 200
                                        if events_answered:
                                            data = await ev.json()
                                    # Dropped only when BOTH endpoints answered cleanly and empty: a 429 or 5xx on /events leaves `data`
                                    # empty too, and an outage must not purge the watch list (hand-added slugs included).
                                    if events_answered and isinstance(data, list) and not data:
                                        dead_slugs.append(slug)
                                
                                # Gamma returns Events, which contain Markets. The
                                # parent is kept rather than flattened away: a
                                # multi-choice question ("who wins the nomination")
                                # is modelled as one binary market per candidate,
                                # so the *field* only exists at the event level.
                                # Verified live: 23 of 25 events carry 3+ sibling
                                # markets and every one has a groupItemTitle.
                                if not isinstance(data, list):
                                    continue
                                markets = _pair_markets_with_events(data, slug)

                                for market, parent_event in markets:
                                    if not isinstance(market, dict) or market.get("closed"): 
                                        continue
                                    if not belongs_to_slug(market, parent_event, slug):
                                        swallowed("collector_prediction.slug_mismatch", ValueError(f"{market.get('slug')} returned for {slug}"), logger)
                                        continue

                                    question = market.get("question", "")
                                    tokens = market.get("clobTokenIds", [])
                                    if isinstance(tokens, str):
                                        try:
                                            tokens = json.loads(tokens)
                                        except (json.JSONDecodeError, TypeError, Exception):
                                            parser_skip("collector-prediction", "update_subscriptions")
                                            continue
                                    
                                    # Gamma calls these "outcomes" and "outcomePrices".
                                    # Verified against the live API: "outcomeNames" is
                                    # absent from every market, so reading it produced an
                                    # empty list, every token fell through to the
                                    # "Outcome {i}" placeholder, and the real names were
                                    # never seen downstream.
                                    outcomes = _json_list(market.get("outcomes"))
                                    if not outcomes:
                                        outcomes = _json_list(market.get("outcomeNames"))
                                    prices = _json_list(market.get("outcomePrices"))

                                    for i, token_id in enumerate(tokens):
                                        outcome_name = str(outcomes[i]) if i < len(outcomes) else f"Outcome {i}"
                                        is_new = token_id not in subscribed and token_id not in new_assets
                                        id_to_label[token_id] = f"{slug} | {question} | {outcome_name}"
                                        # Rewritten on every poll, not only on first
                                        # sight.
                                        #
                                        # This whole block sat behind the
                                        # "unseen token" guard, so the field's
                                        # odds were captured once when the
                                        # collector first subscribed and never
                                        # again. Enrichment republishes them to
                                        # sentinel:prediction:outcomes:* with a
                                        # seven-day TTL and the agents' categorical
                                        # resolver ranks outcomes from that key to
                                        # decide which one won -- so a race whose
                                        # leader changed after subscribe time was
                                        # graded against the odds as they stood on
                                        # the day the process started.
                                        #
                                        # Only the subscription itself is
                                        # once-per-token; the prices are not.
                                        id_to_meta[token_id] = {
                                            "slug": slug,
                                            "question": question,
                                            **_choice_context(market, parent_event),
                                            "outcome_name": outcome_name,
                                            "outcome_index": i,
                                            "outcome_names": [str(o) for o in outcomes],
                                            # The whole field as of this poll. Trades
                                            # carry one leg's price; this keeps the
                                            # other legs visible and current.
                                            "outcome_prices": _price_map(outcomes, prices),
                                            # Dollars traded in this market's life, as of this poll.
                                            "market_volume_usd": market_volume(market),
                                            "resolution_date": (
                                                market.get("endDate")
                                                or market.get("end_date_iso")
                                                or (parent_event.get("endDate") if isinstance(parent_event, dict) else None)
                                            ),
                                        }
                                        looked_up[token_id] = followed_markets.entry(id_to_label[token_id], id_to_meta[token_id], time.time())
                                        if is_new:
                                            new_assets.append(token_id)
                            else:
                                logger.error(f"Gamma API error for {slug}: HTTP {resp.status}")

                    except Exception as e:
                        logger.error(f"Gamma API connection error for {slug}: {e}")
                
                if dead_slugs:
                    try:
                        await redis_client.raw.srem(redis_key, *dead_slugs)
                        logger.info("Polymarket watch list: dropped %d slug(s) that answer nothing open on /markets or /events", len(dead_slugs))
                    except Exception as exc:
                        swallowed("collector_prediction.prune_dead_slugs", exc, logger)
                if new_assets:
                    await ws.send(json.dumps(subscribe_frame(new_assets, first=not subscribed)))
                    subscribed.update(new_assets)
                    subscribed_once.set()
                    logger.info(f"Polymarket: Subscribed to {len(new_assets)} new outcome tokens.")
                if looked_up:
                    try:
                        await redis_client.raw.hset(followed_markets.KEY, mapping=looked_up)
                    except Exception as exc:
                        swallowed("collector_prediction.keep_followed", exc, logger)
                
            except Exception as e:
                logger.error(f"Polymarket sync error: {e}")

            await asyncio.sleep(300)

    while True:
        try:
            async with websockets.connect(url, ping_interval=20) as ws:
                logger.info("Connected to Polymarket CLOB")

                async with aiohttp.ClientSession() as session:
                    subscribed_once = asyncio.Event()
                    injector_task = safe_create_task(update_subscriptions(ws, session, subscribed_once))
                    ping_task = safe_create_task(keep_alive(ws, subscribed_once))

                    try:
                        while True:
                            message = await ws.recv()
                            try:
                                data = json.loads(message)
                            except ValueError:
                                # A text reply (PONG, or a refusal) is not data. It used to end the connection.
                                if str(message).strip() != "PONG":
                                    swallowed("collector_prediction.non_json_frame", ValueError(str(message)[:80]), logger)
                                continue
                            events = data if isinstance(data, list) else [data]

                            for event in events:
                                if not isinstance(event, dict):
                                    continue
                                if event.get("event_type") in ("trade", "last_trade_price"):
                                    asset_id = event.get("asset_id")
                                    try:
                                        price = float(event.get("price", 0.0))
                                        size = float(event.get("size", 0.0))
                                    except (TypeError, ValueError):
                                        parser_skip("collector-prediction", "polymarket_trade")
                                        continue
                                    if not (math.isfinite(price) and math.isfinite(size) and price >= 0.0 and size >= 0.0):
                                        continue
                                    notional_usd = price * size

                                    label = id_to_label.get(asset_id, "UNKNOWN")
                                    meta = id_to_meta.get(asset_id, {})

                                    outcome_name = meta.get("outcome_name") or (
                                        label.split(" | ")[-1] if " | " in label else ""
                                    )
                                    outcome_names = meta.get("outcome_names") or []
                                    clean_outcome = outcome_name.strip().lower()

                                    # A CLOB token price is already the probability of
                                    # that one outcome, so the traded leg is known
                                    # exactly whatever the market's shape.
                                    leg_prob = round(price, 4) if price <= 1.0 else round(price / 100.0, 4)
                                    outcome_prices = dict(meta.get("outcome_prices") or {})
                                    if outcome_name:
                                        outcome_prices[outcome_name] = leg_prob

                                    if _is_binary_market(outcome_names) or not outcome_names:
                                        # Two-sided market: the complement is the other
                                        # side, and yes/no is a true description of it.
                                        if clean_outcome in _BINARY_NO:
                                            no_prob = leg_prob
                                            yes_prob = round(max(0.0, 1.0 - leg_prob), 4)
                                        else:
                                            yes_prob = leg_prob
                                            no_prob = round(max(0.0, 1.0 - leg_prob), 4)
                                    else:
                                        # Several named outcomes. 1 - price is the
                                        # probability of "any other candidate", not of
                                        # "no", so publishing it as no_probability
                                        # asserts something the market never priced.
                                        yes_prob = None
                                        no_prob = None

                                    if yes_prob is None:
                                        logger.info(f"Polymarket Trade Found | {size} shares @ ${price} | {label} | "
                                                    f"P({outcome_name}): {leg_prob} of {len(outcome_names)} outcomes")
                                    else:
                                        logger.info(f"Polymarket Trade Found | {size} shares @ ${price} | {label} | YesProb: {yes_prob} | NoProb: {no_prob}")

                                    # STATELESS: Pipe directly to Kafka. Let Enrichment score anomalies.
                                    raw_event = RawEvent(
                                        source="polymarket",
                                        occurred_at=datetime.now(timezone.utc),
                                        raw_payload={
                                            "asset_id": asset_id,
                                            "asset_label": label,
                                            "side": event.get("side", ""),
                                            "price": price,
                                            "size_shares": size,
                                            "notional_usd": notional_usd,
                                            "market_volume_usd": meta.get("market_volume_usd"),
                                            "yes_probability": yes_prob,
                                            "no_probability": no_prob,
                                            "outcome_name": outcome_name,
                                            "outcome_prices": outcome_prices or None,
                                            "outcome_names": outcome_names or None,
                                            "outcome_index": meta.get("outcome_index"),
                                            "is_binary": _is_binary_market(outcome_names) if outcome_names else None,
                                            "market_question": meta.get("question") or "",
                                            "market_slug": meta.get("slug") or "",
                                            "resolution_date": meta.get("resolution_date"),
                                            # The field this leg belongs to, when it
                                            # belongs to one.
                                            "choice_name": meta.get("choice_name"),
                                            "choice_space": meta.get("choice_space") or None,
                                            "choice_prices": meta.get("choice_prices") or None,
                                            "event_title": meta.get("event_title") or "",
                                            "event_slug": meta.get("event_slug") or "",
                                            "is_multi_choice": bool(meta.get("is_multi_choice"))
                                        }
                                    )
                                    await producer.send(Topics.RAW_PREDICTION, raw_event.model_dump(), key="polymarket")
                                    orders.add(raw_event.occurred_at, raw_event.raw_payload)
                                    _collector_metrics("collector-prediction").ingested()
                    finally:
                        injector_task.cancel()
                        ping_task.cancel()

        except Exception as e:
            logger.error(f"Polymarket WS Error: {e}. Reconnecting...")
            await asyncio.sleep(5)

# ── KALSHI POLLER ─────────────────────────────────────────────────────────────

async def poll_kalshi(producer: SentinelProducer):
    """
    Polls Kalshi REST API for active event volumes.
    STATELESS: Sends raw volume to Kafka for Enrichment to calculate Deltas/Spikes.
    """
    session_timeout = aiohttp.ClientTimeout(total=30)
    # Last (price, volume) sent per market: the enricher turns every message
    # into a stored event, so an unchanged market is not sent again.
    last_sent: dict = {}

    async with aiohttp.ClientSession(timeout=session_timeout) as session:
        while True:
            for series in KALSHI_SERIES:
                try:
                    url = f"{KALSHI_BASE_URL}/markets?series_ticker={series}&status=open&limit=200"
                    async with session.get(url) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            markets = [m for m in data.get("markets") or []
                                       if str(m.get("ticker") or "").endswith(KALSHI_ONLY.get(series, ""))]

                            # 1. Filter only open, non-expired markets with trading activity
                            open_markets = []
                            for market in kalshi_live_markets(markets, datetime.now(timezone.utc)):
                                
                                # Read once to reject expired markets, and then
                                # thrown away -- while `PredictionMarketData`
                                # declares `resolution_date` and the enricher reads
                                # it by that name, so the field was null on every
                                # prediction event the platform has ever produced.
                                #
                                # A contract at 67% resolving in three weeks is a
                                # tradeable claim; the same 67% resolving in 2028 is
                                # noise, and nothing downstream could tell them
                                # apart. The frontend declares the field too.
                                exp_ts = kalshi_expiry(market)
                                if exp_ts:
                                    try:
                                        exp_dt = datetime.fromisoformat(exp_ts.replace('Z', '+00:00'))
                                        if exp_dt < datetime.now(timezone.utc):
                                            continue
                                    except Exception as _exc:
                                        swallowed("collector_prediction.poll_kalshi", _exc, logger)
                            
                                open_markets.append(market)

                            # 2. Publish the most-traded live markets of the series
                            for market in open_markets[:KALSHI_PER_SERIES]:
                                ticker = market.get("ticker")
                                vol = kalshi_volume(market)
                            
                                # Support both legacy cent-based integers and modern dollar-based fields
                                yes_bid_raw = _kalshi_num(market.get("yes_bid"))
                                no_bid_raw = _kalshi_num(market.get("no_bid"))
                                yes_bid_d = _kalshi_num(market.get("yes_bid_dollars"))
                                no_bid_d = _kalshi_num(market.get("no_bid_dollars"))
                                last_px_d = _kalshi_num(market.get("last_price_dollars"))
                                last_px_raw = _kalshi_num(market.get("last_price"))

                                norm_yes_bid = (
                                    round(yes_bid_d, 4) if yes_bid_d is not None and yes_bid_d > 0
                                    else round(yes_bid_raw / 100.0, 4) if yes_bid_raw is not None and yes_bid_raw > 0
                                    else None
                                )
                                norm_no_bid = (
                                    round(no_bid_d, 4) if no_bid_d is not None and no_bid_d > 0
                                    else round(no_bid_raw / 100.0, 4) if no_bid_raw is not None and no_bid_raw > 0
                                    else None
                                )

                                # Standardize probability values (0.0 to 1.0)
                                if norm_yes_bid is not None:
                                    yes_prob = norm_yes_bid
                                elif 0.0 < last_px_d <= 1.0:          # 0.0 is _kalshi_num's "absent", not a trade at zero
                                    yes_prob = round(last_px_d, 4)
                                elif 0.0 < last_px_raw <= 100.0:
                                    yes_prob = round(last_px_raw / 100.0, 4)
                                else:
                                    parser_skip("collector-prediction", "kalshi_unpriced")
                                    continue

                                if norm_no_bid is not None:
                                    no_prob = norm_no_bid
                                else:
                                    no_prob = round(max(0.0, 1.0 - yes_prob), 4)

                                price_usd = yes_prob
                                if last_sent.get(ticker) == (yes_prob, vol):
                                    continue

                                event = RawEvent(
                                    source="kalshi",
                                    occurred_at=datetime.now(timezone.utc),
                                    raw_payload={
                                        "ticker": ticker,
                                        "title": market.get("title"),
                                        "total_volume": vol,
                                        "price": price_usd,
                                        "yes_bid": norm_yes_bid,
                                        "no_bid": norm_no_bid,
                                        "yes_probability": yes_prob,
                                        "no_probability": no_prob,
                                        # The expiry this poller already read, in
                                        # the name the enricher and the frontend
                                        # both ask for. It was fetched, used to
                                        # reject expired markets, and dropped.
                                        "resolution_date": kalshi_expiry(market),
                                    }
                                )
                                await producer.send(Topics.RAW_PREDICTION, event.model_dump(), key=ticker)
                                last_sent[ticker] = (yes_prob, vol)
                                _collector_metrics("collector-prediction").ingested()
                            
                        else:
                            text = await resp.text()
                            logger.error(f"Kalshi API Rejected Connection: HTTP {resp.status} - {text[:200]}")
                except Exception as e:
                    logger.error(f"Kalshi polling error ({series}): {e!r}")
                await asyncio.sleep(KALSHI_REQUEST_SPACING_SEC)

            await asyncio.sleep(KALSHI_POLL_SEC)

# ── ORCHESTRATION ─────────────────────────────────────────────────────────────

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL PREDICTION MARKET COLLECTOR (STATELESS)")
    logger.info("=" * 60)

    producer = SentinelProducer(service_name="collector-prediction")
    await producer.start()
    redis_client = await get_redis()
    
    # §1.1 Universal heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-prediction")
    await metrics.start(redis_client)
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "collector-prediction"))

    try:
        await asyncio.gather(
            stream_polymarket(producer, redis_client),
            poll_kalshi(producer),
            poll_settlements(redis_client),
        )

    except KeyboardInterrupt:
        logger.info("Shutting down prediction collector...")
    finally:
        hb_task.cancel()
        await producer.close()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())