"""
services/api_gateway/routes/events.py

This file defines the API endpoints for raw domain events.
It allows users to fetch lists of recent events filtered by domain (maritime, cyber, etc.)
and anomaly score, or dive deep into the full JSON payload of a single specific event.

ARCHITECTURAL UPGRADES:
- Removed `async def` from routes performing synchronous `db.query()` operations. 
  FastAPI will now safely offload these to a background thread pool, preventing ASGI Event Loop starvation.
- Updated DOMAIN_TO_COLUMN mapping to support the full Multi-Domain architecture.
"""

import asyncio
import logging
import re
import time
from typing import Annotated, Optional
from fastapi import APIRouter, HTTPException, Query, Depends, WebSocket, WebSocketDisconnect
from services.api_gateway.dependencies import get_db, get_redis_optional, verify_websocket_api_key, websocket_session_still_valid
from services.api_gateway.live_feed import LiveItem, feed_for
from shared.utils.bet_orders import QUIET_TAG
from shared.utils.news_corroboration import also_reported_by
from shared.utils.quiet_failures import swallowed
from shared.utils.response_cache import cache_key, cached_json

logger = logging.getLogger("api-gateway.events")
router = APIRouter(prefix="/api/v1/events", tags=["Domain Events"])

# ARCHITECTURAL FIX: Explicitly map API Domain routes to strict DB Schema Columns
# Anything shaped like an event id is not a domain name.
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)

# Updated to support Sentinel's full multi-domain expansion
DOMAIN_TO_COLUMN = {
    "maritime": "vessel_data",
    "aviation": "flight_data",
    "financial": "financial_data",
    "tradfi": "financial_data",          # Route traditional finance to the financial_data column
    "crypto": "crypto_data",             # New Multi-Domain Schema
    "prediction": "prediction_market_data", # New Multi-Domain Schema
    "cyber": "security_data",
    "news": "headline" # News doesn't have a JSONB column, it uses the headline/summary natively
}

# What "news" means to this endpoint: a row carrying no domain payload at all.
#
# It is the ELSE arm of the `domain` CASE below, written as a predicate so the
# filter and the label cannot drift apart. Every other domain is defined by the
# presence of its column; this one is defined by the absence of all of them.
NEWS_PREDICATE = (
    "crypto_data IS NULL AND prediction_market_data IS NULL "
    "AND vessel_data IS NULL AND flight_data IS NULL "
    "AND security_data IS NULL AND financial_data IS NULL"
)

from datetime import datetime

@router.get("/{domain}")
async def get_domain_events(
    domain: str, 
    limit: int = Query(50, le=500),
    region_spread: int = Query(
        0,
        ge=0,
        le=5,
        description=(
            "Reserve this many of the newest rows for each region before the "
            "rest of the page is filled by recency. 0 keeps pure recency."
        ),
    ),
    min_anomaly: float = Query(0.0, ge=0.0, le=1.0),
    start_time: Optional[str] = Query(None, description="Optional ISO start timestamp"),
    end_time: Optional[str] = Query(None, description="Optional ISO end timestamp"),
    types: Optional[str] = Query(
        None,
        max_length=200,
        description="Comma-separated event types to keep, e.g. equity_block,options_flow",
    ),
    skip_quiet_bets: Annotated[bool, Query(description="Leave out bets enrichment tagged as too small to matter")] = False,
    db = Depends(get_db),
    redis = Depends(get_redis_optional),
):
    """Dynamic endpoint to fetch events for a specific domain or all domains with time-window filtering."""
    domain = domain.lower()

    if _UUID_RE.match(domain):
        raise HTTPException(
            status_code=404,
            detail=f"'{domain}' is not a domain. For a single event use /events/detail/{domain}.",
        )
    if domain != "all" and domain not in DOMAIN_TO_COLUMN:
        raise HTTPException(
            status_code=404,
            detail=(
                f"'{domain}' is not a domain. Known domains: "
                f"{', '.join(sorted(DOMAIN_TO_COLUMN))}, all."
            ),
        )

    async def _compute():
        return await _query_domain_events(
            domain=domain,
            limit=limit,
            region_spread=region_spread,
            min_anomaly=min_anomaly,
            start_time=start_time,
            end_time=end_time,
            types=types,
            skip_quiet_bets=skip_quiet_bets,
            db=db,
        )

    raw_redis = getattr(redis, "raw", None)
    if start_time is None and end_time is None and raw_redis is not None and callable(getattr(raw_redis, "get", None)):
        return await cached_json(
            raw_redis,
            cache_key(
                "events_domain",
                domain=domain,
                limit=limit,
                region_spread=region_spread,
                min_anomaly=min_anomaly,
                types=(types or "").strip().lower(),
                skip_quiet_bets=skip_quiet_bets,
            ),
            _compute,
            ttl=8,
            max_stale=30,
        )
    return await _compute()


async def _query_domain_events(
    *,
    domain: str,
    limit: int,
    region_spread: int,
    min_anomaly: float,
    start_time: Optional[str],
    end_time: Optional[str],
    types: Optional[str],
    skip_quiet_bets: bool,
    db,
):
    try:
        where_clauses = ["anomaly_score >= $1"]
        params = [min_anomaly]
        param_idx = 2

        if start_time:
            where_clauses.append(f"occurred_at >= ${param_idx}")
            params.append(datetime.fromisoformat(start_time.replace("Z", "+00:00")))
            param_idx += 1

        if end_time:
            where_clauses.append(f"occurred_at <= ${param_idx}")
            params.append(datetime.fromisoformat(end_time.replace("Z", "+00:00")))
            param_idx += 1

        if types:
            # A panel about one kind of event asks for that kind. The block-trade
            # panel read every tradfi event and labelled each non-option one a
            # block: volume anomalies and futures moves as "0 shares block, $0.00".
            wanted = [t.strip().lower() for t in types.split(",") if t.strip()]
            if wanted:
                where_clauses.append(f"type = ANY(${param_idx})")
                params.append(wanted)
                param_idx += 1

        if skip_quiet_bets:
            # Only BIG_BETS_JOINED sets this tag, so with that switch off nothing is left out.
            where_clauses.append(f"NOT (${param_idx} = ANY(COALESCE(tags, '{{}}')))")
            params.append(QUIET_TAG)
            param_idx += 1

        where_sql = " AND ".join(where_clauses)
        limit_idx = f"${param_idx}"
        params.append(limit)

        # An identifier is not a domain. /events/{domain} and /events/detail/{id}
        # sit next to each other, and a caller reaching for the wrong one used to
        # get the newest fifty events of every kind rather than an error -- a
        # plausible-looking answer to a question nobody asked. The client did
        # exactly that, and its event inspector rendered the resulting array as
        # "no structured detail".
        if _UUID_RE.match(domain):
            raise HTTPException(
                status_code=404,
                detail=f"'{domain}' is not a domain. For a single event use /events/detail/{domain}.",
            )

        # A domain nobody defined is a routing mistake, not a request for
        # everything. The UUID guard above already establishes that shape as a
        # 404; the same reasoning applies to "aviaton" or "predictions".
        if domain != "all" and domain not in DOMAIN_TO_COLUMN:
            raise HTTPException(
                status_code=404,
                detail=(
                    f"'{domain}' is not a domain. Known domains: "
                    f"{', '.join(sorted(DOMAIN_TO_COLUMN))}, all."
                ),
            )

        if domain == "all":
            # `source` and `domain` are returned because the client cannot derive
            # either. Without them the feed guessed the domain from a substring of
            # `type` -- and "market_anomaly" contains "market", so every Coinbase
            # candle anomaly was labelled TRADFI -- then invented a provider name
            # to match, crediting crypto ticks to an "AlphaVantage Feed" this
            # deployment does not use. The domain is decided here by which payload
            # column the row actually carries, which is the only authoritative
            # answer.
            query = f"""
                SELECT event_id, type, occurred_at, primary_entity_id, primary_entity_name, primary_entity_name as entity_name, region, anomaly_score,
                       source,
                       -- The side of a block lives in its tags (aggressor_buy /
                       -- aggressor_sell), and the block panel reads it there; not
                       -- returned, every block read "Not known" (18 Dec 2026).
                       COALESCE(tags, '{{}}') AS tags,
                       CASE
                           WHEN crypto_data IS NOT NULL THEN 'crypto'
                           WHEN prediction_market_data IS NOT NULL THEN 'prediction'
                           WHEN vessel_data IS NOT NULL THEN 'maritime'
                           WHEN flight_data IS NOT NULL THEN 'aviation'
                           WHEN security_data IS NOT NULL THEN 'cyber'
                           WHEN financial_data IS NOT NULL THEN 'tradfi'
                           ELSE 'news'
                       END AS domain,
                       COALESCE(latitude, ST_Y(coordinates::geometry)) as latitude,
                       COALESCE(longitude, ST_X(coordinates::geometry)) as longitude,
                       headline,
                       summary,
                       -- The row's actual domain payload, not its prose.
                       --
                       -- This was `summary as domain_data`: a text column
                       -- aliased into the field every consumer treats as the
                       -- structured payload. DataGrid flattens an object and
                       -- returns nothing for a string, so the event inspector
                       -- rendered "No structured detail available" for any row
                       -- from this branch -- while the data sat in the very
                       -- columns being skipped. The branch also returned no
                       -- headline at all, leaving the feed to reconstruct one.
                       COALESCE(
                           crypto_data, prediction_market_data, vessel_data,
                           flight_data, security_data, financial_data
                       ) AS domain_data
                FROM events
                WHERE {where_sql}
                ORDER BY occurred_at DESC LIMIT {limit_idx}
            """
        else:
            # `target_column` comes from the fixed DOMAIN_TO_COLUMN mapping, never
            # from the request, so interpolating it carries no injection risk.
            target_column = DOMAIN_TO_COLUMN[domain]

            # Restrict to rows that actually belong to this domain. Without this
            # the endpoint projected the domain column but filtered on nothing,
            # so /events/maritime returned the newest events of ANY type -- news
            # headlines with an empty domain_data -- and the map had no
            # coordinates to plot even though vessel rows existed.
            if domain == "news":
                # News is the one domain defined by absence, and it was the one
                # routed past this filter entirely: the branch condition read
                # `or domain == "news"`, so /events/news meant "newest N events
                # of any kind". Measured on the live table, the newest 50 rows
                # were 26 crypto transfers, 22 vessel positions, 2 vessel_static
                # and zero headlines -- while ~250 headlines from 30 feeds sat
                # in the same table, unreachable through the endpoint named for
                # them.
                #
                # Defined here exactly as this endpoint's own `domain` CASE
                # defines it, so the rows returned by /events/news are precisely
                # the rows /events/all labels 'news'. Any other definition makes
                # the two disagree.
                domain_sql = f"{where_sql} AND {NEWS_PREDICATE}"
                # There is no payload column to project. `headline` is text, and
                # aliasing text into domain_data is the defect recorded above:
                # DataGrid flattens an object and renders nothing for a string.
                domain_data_sql = "NULL::jsonb"
            else:
                domain_sql = (
                    f"{where_sql} AND {target_column} IS NOT NULL "
                    f"AND {target_column}::text NOT IN ('{{}}', 'null')"
                )
                domain_data_sql = target_column
            # Interleaved by sub-type, not purely by recency.
            #
            # A domain is not one stream. Crypto carries transfers, spot trades,
            # liquidations, perp funding and market anomalies, and their rates
            # differ by three orders of magnitude: on-chain transfers arrive at
            # ~10,000/hour while perp funding updates 12 every five minutes.
            # Under a plain ORDER BY occurred_at DESC the loud sub-type takes
            # every row -- measured: 200 crypto events returned, none of them
            # carrying a funding rate, while the database held 24 such events
            # from the preceding half hour. The data was collected, enriched and
            # stored correctly and was still invisible to the caller.
            #
            # So each sub-type gets a guaranteed share of the page, and whatever
            # is left over is filled by recency as before. Callers that want a
            # single sub-type still filter on `type` themselves.
            # `limit` is the request's own value; limit_idx is only its SQL
            # placeholder and cannot be divided.
            per_type = max(3, int(limit) // 8)
            # The window functions run over a bounded pool, not the whole domain.
            #
            # Ranking every matching row to return fifty is work proportional to
            # history: crypto alone holds 131,937 rows, and once headline and
            # summary joined the projection the materialisation pushed this past
            # a 90-second timeout. The pool is the most recent `candidate_pool`
            # rows by time -- an index-supported read -- and the interleaving
            # then happens inside it. A sub-type absent from the newest few
            # thousand events is not something a live feed should surface.
            candidate_pool = max(2000, limit * 40)

            # Rows held for regions that would otherwise never reach the page.
            #
            # Ranking the candidate pool by region cannot do this, because the
            # pool is the newest `candidate_pool` rows and the quiet regions are
            # not in it. Measured here: the newest 250 maritime rows span 184
            # seconds and carry seven regions, all of them busy ones. Singapore
            # Approach and Taiwan Territorial alone produce about 4,400 vessel
            # events an hour, while the Strait of Hormuz produced four in a day
            # -- so no limit this endpoint can afford to scan will reach it.
            #
            # The held rows are fetched by their own lookup instead, one index
            # seek per region, and unioned into the pool before ranking. On the
            # index added in migration 0028 that is 16ms for the region list and
            # 6ms for the seeks; without it, 83 seconds.
            region_cte = ""
            region_union = ""
            region_admit = ""
            region_priority = ""
            if region_spread > 0:
                region_cte = f"""region_held AS (
                    SELECT e.* FROM (
                        SELECT DISTINCT region FROM events
                        WHERE {domain_sql} AND region IS NOT NULL
                          AND occurred_at > NOW() - INTERVAL '7 days'
                    ) r
                    CROSS JOIN LATERAL (
                        SELECT * FROM events
                        WHERE region = r.region AND {domain_sql}
                          AND occurred_at > NOW() - INTERVAL '7 days'
                        ORDER BY occurred_at DESC
                        LIMIT {int(region_spread)}
                    ) e
                ), """
                region_union = "UNION SELECT * FROM region_held"
                region_admit = "OR event_id IN (SELECT event_id FROM region_held)"
                region_priority = (
                    "CASE WHEN event_id IN (SELECT event_id FROM region_held) "
                    "THEN 0 ELSE 3 END +"
                )
            query = f"""
                WITH {region_cte}recent AS (
                    SELECT * FROM (
                        SELECT * FROM events
                        WHERE {domain_sql}
                        ORDER BY occurred_at DESC
                        LIMIT {candidate_pool}
                    ) pool
                    {region_union}
                ), domain_events AS (
                    SELECT event_id, type, occurred_at, primary_entity_id, primary_entity_name,
                           primary_entity_name as entity_name, region, anomaly_score,
                           source, COALESCE(tags, '{{}}') AS tags,
                           CASE
                               WHEN crypto_data IS NOT NULL THEN 'crypto'
                               WHEN prediction_market_data IS NOT NULL THEN 'prediction'
                               WHEN vessel_data IS NOT NULL THEN 'maritime'
                               WHEN flight_data IS NOT NULL THEN 'aviation'
                               WHEN security_data IS NOT NULL THEN 'cyber'
                               WHEN financial_data IS NOT NULL THEN 'tradfi'
                               ELSE 'news'
                           END AS domain,
                           COALESCE(latitude, ST_Y(coordinates::geometry)) as latitude,
                           COALESCE(longitude, ST_X(coordinates::geometry)) as longitude,
                           headline,
                           summary,
                           {domain_data_sql} as domain_data,
                           ROW_NUMBER() OVER (PARTITION BY type ORDER BY occurred_at DESC) as type_rank,
                           ROW_NUMBER() OVER (ORDER BY occurred_at DESC) as overall_rank
                    FROM recent
                ), picked AS (
                    -- Selected by interleave, presented by recency.
                    --
                    -- Ordering this union by occurred_at and cutting it back to
                    -- `limit` undid the interleaving entirely: `overall_rank <=
                    -- limit` already names the newest `limit` rows of the pool,
                    -- and every row admitted by `type_rank` is older than those
                    -- by construction, so the truncation dropped exactly the
                    -- rows the partition existed to reserve. The result was
                    -- identical to a plain ORDER BY occurred_at DESC, at the
                    -- cost of two window functions.
                    --
                    -- Ranking the reserved rows ahead of the recency fill is
                    -- what actually reserves the share: every sub-type's newest
                    -- `per_type` rows are taken first, and only the remainder of
                    -- the page is handed to recency, as intended. The outer
                    -- query restores the chronological order callers expect.
                    SELECT event_id, type, occurred_at, primary_entity_id, primary_entity_name,
                           entity_name, region, anomaly_score, source, tags, domain,
                           latitude, longitude, headline, summary, domain_data
                    FROM domain_events
                    WHERE type_rank <= {per_type} OR overall_rank <= {limit_idx}
                          {region_admit}
                    -- Held rows rank first, for the same reason the per-type
                    -- reservation does: they are older than the recency fill by
                    -- construction, so anything that sorts them by time alone
                    -- drops exactly the rows the reservation exists to keep.
                    ORDER BY ({region_priority}
                              CASE WHEN type_rank <= {per_type} THEN 1 ELSE 2 END) ASC,
                             occurred_at DESC
                    LIMIT {limit_idx}
                )
                SELECT event_id, type, occurred_at, primary_entity_id, primary_entity_name,
                       entity_name, region, anomaly_score, source, tags, domain,
                       latitude, longitude, headline, summary, domain_data
                FROM picked
                ORDER BY occurred_at DESC
            """

        rows = await db.query(query, *params)

        # The payload under the name the client's own contract gives it.
        #
        # Both branches project the domain payload as `domain_data` -- a single
        # generic key, so one component can flatten any row. Every typed reader
        # asks for the specific name instead, because that is what
        # `NormalizedEvent` declares and what the websocket feed sends:
        # `security_data`, `crypto_data`, `vessel_data` and the rest.
        #
        # Nothing bridged the two. `CyberIntelligencePanel` fetches
        # /events/cyber and counts `e.security_data?.cisa_kev`, so that headline
        # was zero no matter what the cyber feed carried; its CVE/CVSS detail
        # block is gated on `selectedEvent.security_data` and never opened at
        # all; and `domain.ts` decides a row is cyber by `if (e.security_data)`,
        # which was false for every row this endpoint has ever returned. The
        # merged feed hid it: rows arriving over the websocket do carry the
        # named key, so the same list held some events that worked and some
        # that did not.
        #
        # Aliased, not copied twice over the wire -- both keys reference the
        # same decoded payload object.
        named = []
        for row in rows:
            item = dict(row)
            column = DOMAIN_TO_COLUMN.get(item.get("domain") or "")
            # "news" maps to `headline`, which is not a payload column.
            if column and column.endswith("_data") and item.get("domain_data") is not None:
                item[column] = item["domain_data"]
            named.append(item)
        if domain == "news":
            # How widely each story is carried among the rows on this page.
            carried = await asyncio.to_thread(also_reported_by, named)
            for item, others in zip(named, carried):
                item["also_reported_by"] = others
        return named

    except HTTPException:
        # A deliberate 4xx is an answer, not a fault. Re-raised untouched: the
        # blanket handler below turned the "that is an event id, not a domain"
        # 404 into a 500 reading "Database query failed", which points an
        # operator at the database over a routing mistake in the caller.
        raise
    except Exception as e:
        logger.error(f"Failed to fetch {domain} events: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Database query failed")
    
from typing import Optional

@router.get("/detail/{event_id}")
async def get_event_detail(
    event_id: str, 
    lookback_days: Optional[int] = Query(None, ge=1, le=365, description="Optional lookback window in days to constrain hypertable chunk scans"),
    db = Depends(get_db)
):
    """
    Fetch the complete JSON payload for a single specific event.
    """
    try:
        if lookback_days:
            query = f"SELECT * FROM events WHERE event_id = $1 AND occurred_at >= NOW() - INTERVAL '{int(lookback_days)} days'"
            result = await db.query(query, event_id)
        else:
            result = await db.query("SELECT * FROM events WHERE event_id = $1", event_id)

        if not result:
            raise HTTPException(status_code=404, detail="Event not found")
        
        event_dict = dict(result[0])
        # Optimize payload: ensure top-level latitude & longitude are populated
        vd = event_dict.get("vessel_data")
        fd = event_dict.get("flight_data")
        if event_dict.get("latitude") is None:
            if isinstance(vd, dict) and vd.get("latitude") is not None:
                event_dict["latitude"] = vd["latitude"]
            elif isinstance(fd, dict) and fd.get("latitude") is not None:
                event_dict["latitude"] = fd["latitude"]
        if event_dict.get("longitude") is None:
            if isinstance(vd, dict) and vd.get("longitude") is not None:
                event_dict["longitude"] = vd["longitude"]
            elif isinstance(fd, dict) and fd.get("longitude") is not None:
                event_dict["longitude"] = fd["longitude"]

        return event_dict
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to fetch event details: {e}")
        raise HTTPException(status_code=500, detail="Database query failed")


# ── REAL-TIME WEBSOCKET LIVE FEED ─────────────────────────────────────────────

MAX_LIVE_SOCKETS = 100
LIVE_WAIT_SEC = 4.0             # how often a quiet socket looks at its session
LIVE_SEND_TIMEOUT_SEC = 10.0
SESSION_RECHECK_SEC = 60.0
MAX_LIVE_SOCKETS_PER_USER = 10
_open_live_sockets = 0
_open_live_sockets_by_user: dict[str, int] = {}


def _ws_user_key(websocket: WebSocket) -> str:
    state = getattr(websocket, "state", None)
    user = getattr(state, "user_id", None) or getattr(state, "identity", None)
    if user:
        return str(user)
    from services.api_gateway.dependencies import client_address

    addr = client_address(websocket)
    return addr if addr and addr != "unknown" else str(getattr(getattr(websocket, "client", None), "host", None) or "unknown")


@router.websocket("/ws/live-feed")
async def websocket_live_feed(websocket: WebSocket, min_anomaly: float = Query(0.0)):
    """Real-time WebSocket event stream for zero-latency dashboard visualization."""
    # Authenticate BEFORE accepting the connection (Phase 1.1)
    if not await verify_websocket_api_key(websocket):
        return
    global _open_live_sockets
    user_key = _ws_user_key(websocket)
    if _open_live_sockets >= MAX_LIVE_SOCKETS:
        logger.warning("Live feed refused: %d sockets are already open.", _open_live_sockets)
        await websocket.close(code=1013, reason="Too many live connections")
        return
    if _open_live_sockets_by_user.get(user_key, 0) >= MAX_LIVE_SOCKETS_PER_USER:
        logger.warning("Live feed refused for %s: per-user socket limit (%d) reached.", user_key, MAX_LIVE_SOCKETS_PER_USER)
        await websocket.close(code=1013, reason="Too many live connections for this user")
        return
    _open_live_sockets += 1
    _open_live_sockets_by_user[user_key] = _open_live_sockets_by_user.get(user_key, 0) + 1
    try:
        await _stream_live_feed(websocket, min_anomaly)
    finally:
        _open_live_sockets -= 1
        remaining = _open_live_sockets_by_user.get(user_key, 1) - 1
        if remaining <= 0:
            _open_live_sockets_by_user.pop(user_key, None)
        else:
            _open_live_sockets_by_user[user_key] = remaining


async def _stream_live_feed(websocket: WebSocket, min_anomaly: float) -> None:
    redis_client = getattr(getattr(websocket, "app", None), "state", None)
    redis_obj = getattr(redis_client, "redis", None)
    raw = getattr(redis_obj, "raw", None)
    if raw is None:
        logger.warning("Live feed unavailable: Redis client is not initialized.")
        await websocket.close(code=1013, reason="Live feed temporarily unavailable")
        return
    await websocket.accept()
    feed = feed_for(raw)
    queue = await feed.join()
    try:
        await _send_live_feed(websocket, min_anomaly, queue)
    finally:
        await feed.leave(queue)


async def _send_live_feed(websocket: WebSocket, min_anomaly: float, queue: "asyncio.Queue[LiveItem]") -> None:
    db = getattr(websocket.app.state, "db", None)
    logger.info("Client connected to /ws/live-feed streaming endpoint.")
    
    # 1. Immediately send recent multi-domain live events from TimescaleDB on connection
    if db:
        try:
            recent_rows = await db.query(
                """
                WITH ranked_events AS (
                    SELECT event_id, type, occurred_at, primary_entity_id, primary_entity_name,
                           primary_entity_name as entity_name, region, anomaly_score, source, summary as headline,
                           tags, crypto_data, financial_data, vessel_data, flight_data, security_data, prediction_market_data,
                           ST_Y(coordinates::geometry) as latitude, ST_X(coordinates::geometry) as longitude,
                           ROW_NUMBER() OVER (PARTITION BY type ORDER BY occurred_at DESC) as rn
                    FROM events
                    -- Without a bound the window ranks every row in the table:
                    -- measured at 4.4 s and 2.07M rows decompressed per socket
                    -- opened, against 30 ms with it. A type silent for a day
                    -- is not live and has no place in the opening backlog.
                    WHERE occurred_at > NOW() - INTERVAL '24 hours'
                )
                SELECT * FROM ranked_events WHERE rn <= 4
                ORDER BY occurred_at DESC
                LIMIT 30;
                """
            )
            for r in recent_rows:
                score = float(r["anomaly_score"] if r.get("anomaly_score") is not None else 0.5)
                if score < min_anomaly:
                    continue
                e_name = r["primary_entity_name"] or r["primary_entity_id"] or "ENTITY_LIVE"
                evt = {
                    "event_id": str(r["event_id"]),
                    "type": r["type"],
                    "occurred_at": r["occurred_at"].isoformat() if hasattr(r["occurred_at"], "isoformat") else str(r["occurred_at"]),
                    "source": r["source"] or "sentinel_stream",
                    "anomaly_score": score,
                    "region": r["region"] or "Global",
                    "headline": r["headline"] or f"Event {r['event_id']} recorded",
                    "primary_entity_name": e_name,
                    "entity_name": e_name,
                    "primary_entity_id": str(r["primary_entity_id"] or e_name),
                    "tags": r.get("tags") or [],
                    "crypto_data": r.get("crypto_data"),
                    "financial_data": r.get("financial_data"),
                    "vessel_data": r.get("vessel_data"),
                    "flight_data": r.get("flight_data"),
                    "security_data": r.get("security_data"),
                    "prediction_market_data": r.get("prediction_market_data"),
                    "latitude": r.get("latitude"),
                    "longitude": r.get("longitude")
                }
                # Only a failed send means the viewer has gone. A slow database raises a timeout too, and must not close the feed.
                try:
                    await asyncio.wait_for(websocket.send_json(evt), timeout=5.0)
                except (WebSocketDisconnect, asyncio.TimeoutError, OSError):
                    logger.info("Client left /ws/live-feed during the opening events.")
                    return
                await asyncio.sleep(0.05)
        except Exception as e:
            # Counted, and named by type: the previous warning printed str(e),
            # which is empty for a timeout, so the log read "Failed to fetch
            # initial events: " with nothing after it.
            swallowed("api_gateway.routes.events.live_feed.backlog", e, logger)

    # 2. Continuous real-time streaming loop
    #
    # The loop only ever sends, so on its own it notices a closed client at the
    # next send -- on a quiet channel, never -- and holds that client's place in
    # the feed until the gateway restarts. Measured: three dropped sockets
    # still subscribed 75 s later. A reader that waits for the disconnect
    # ends the wait at once.
    async def _until_disconnect() -> None:
        while True:
            msg = await websocket.receive()
            if msg.get("type") == "websocket.disconnect":
                return

    reader = asyncio.create_task(_until_disconnect())
    session_checked_at = time.monotonic()
    try:
        while not reader.done():
            if time.monotonic() - session_checked_at >= SESSION_RECHECK_SEC:
                session_checked_at = time.monotonic()
                if not await websocket_session_still_valid(websocket):
                    logger.info("Closing /ws/live-feed: its session has expired or was revoked.")
                    await websocket.close(code=4003, reason="Session expired or revoked")
                    break
            if queue.empty():
                waiting = asyncio.create_task(queue.get())
                try:
                    await asyncio.wait({waiting, reader}, timeout=LIVE_WAIT_SEC, return_when=asyncio.FIRST_COMPLETED)
                    if not waiting.done():
                        continue
                    score, data = waiting.result()
                finally:
                    waiting.cancel()
            else:
                score, data = queue.get_nowait()
            if score >= min_anomaly:
                # Outside any catch-all on purpose: uvicorn reports a send to a
                # closed socket as ClientDisconnected (an OSError), which this
                # Starlette does not translate, and swallowing it kept a dead
                # connection's loop alive.
                # A client that stops reading must not hold the loop and its subscription; a timeout is an OSError.
                await asyncio.wait_for(websocket.send_json(data), LIVE_SEND_TIMEOUT_SEC)
    except (WebSocketDisconnect, OSError):
        logger.info("Client disconnected from /ws/live-feed")
    except Exception as e:
        logger.error(f"WebSocket live feed error: {e}")
    finally:
        reader.cancel()
        if reader.done() and not reader.cancelled() and reader.exception() is not None:
            swallowed("api_gateway.routes.events.live_feed.reader", reader.exception(), logger)
