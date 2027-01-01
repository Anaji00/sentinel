"""
services/api-gateway/routes/scenarios.py

This file defines the API endpoints (routes) for the 'Intelligence' section of our application.
It allows front-end dashboards or external systems to retrieve data about AI-generated scenarios 
and raw correlation clusters from the TimescaleDB database.
"""

import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Optional, Dict, Any
from fastapi import APIRouter, HTTPException, Query, Depends, Request
from services.api_gateway.dependencies import (
    check_rate_limit,
    get_db,
    get_db_optional,
    get_redis_client,
    require_pro,
)
from shared.utils.rbac import has_role_permission, require_role, Role
from pydantic import BaseModel
import json

from shared.broker.base import (
    BrokerInterface,
    OrderSide,
    OrderType,
    OrderStatus,
)
from shared.broker import get_broker, LiveTradingNotArmed
from shared.broker.alpaca import AlpacaBroker
from shared.utils.serialization import to_dto
from shared.utils.audit_ledger import AuditLedger, AuditLedgerUnavailable
from shared.utils.feature_flags import FeatureFlagManager
from shared.utils import scenario_record
from shared.utils import scenario_requests as sr
from shared.utils.scenario_requests import ScenarioRequest
from shared.utils import alert_citations as cites
from shared.utils.alert_record import record as alert_record
from shared.utils.alert_record_reader import AlertRecords
from shared.utils.alert_view import divergence_view
from shared.utils.alert_wording import shown
from shared.utils import security_flag as sf
from shared.utils.producer_grades import rule_family
from shared.utils.quiet_failures import swallowed

# Client-facing shape of a correlation record. Keeps the response contract
# independent of the `correlations` table layout.
CORRELATION_FIELDS = (
    "correlation_id",
    "rule_name",
    # The name to show when it differs from the stored one, which verdicts and grades are kept under (shared/utils/alert_wording.py).
    "title",
    "alert_tier",
    "detected_at",
    "description",
    "tags",
    "scenario",
    "evidence_trail",
    "plain_read",
    # Divergence alerts only (shared/utils/alert_view.py): where the situation stands and the seven-section brief.
    "situation",
    "brief",
    "horizon",
    "breadth",
    "beta",
    "relative_volume",
    "regime",
    # The primary entity and whether it is a security (a ticker with a recent daily bar): the dashboard links a stock page only when true.
    "primary_entity_id",
    "is_security",
    # The rule's family, spelled exactly as the producer-grades rows name it (shared/utils/producer_grades.rule_family), for the alert-quality badge.
    "rule_family",
    # The evidence in counts (shared/utils/alert_citations.py) and what this kind of alert has done before (shared/utils/alert_record.py).
    "support",
    "record",
)

logger = logging.getLogger("api-gateway.scenarios")
router = APIRouter(prefix="/api/v1", tags=["Intelligence"])
_records = AlertRecords()

_CITING_SQL = ("SELECT correlation_id, rule_id, detected_at, trigger_event_id, supporting_event_ids, supporting_headlines, metrics_summary FROM correlations "
               "WHERE correlation_id = $1::uuid")
_CITED_SQL = ("SELECT event_id, type, source, occurred_at, headline, summary, url, primary_entity_id, primary_entity_name, source_details, corroboration "
              "FROM events WHERE event_id = ANY($1::uuid[]) AND occurred_at BETWEEN $2::timestamptz AND $3::timestamptz")
# An alert about other alerts cites them: the same columns, so they open the same way.
_CITED_ALERTS_SQL = ("SELECT correlation_id AS event_id, detected_at AS occurred_at, summary_headline AS headline, rule_name AS summary, "
                     "primary_entity_id, primary_entity_name FROM correlations "
                     "WHERE correlation_id = ANY($1::uuid[]) AND detected_at BETWEEN $2::timestamptz AND $3::timestamptz")

# Generated scenario briefs are LLM output: the one surface with real marginal
# cost per request, which is what makes it the natural paid boundary. The
# analyst platform below it stays free.
@router.get("/scenarios", dependencies=[Depends(require_pro("scenarios"))])
async def get_active_scenarios(
    limit: int = Query(20, ge=1, le=100),
    status: Optional[str] = Query(None, description="e.g., HYPOTHESIS, CONFIRMED, UNDER_REVISE, DENIED"),
    db = Depends(get_db)
):
    """Fetch the latest AI-generated geopolitical scenarios with optional status filtering."""
    try:
        query = "SELECT * FROM scenarios"
        params = []
        
        if status and status.lower() != "all":
            params.append(status.strip())
            # `lower()`, not `toLower()`. The latter is Cypher: this query runs
            # against PostgreSQL, which has no such function, so every request
            # naming a status raised `function tolower(text) does not exist`,
            # was caught by the handler below and returned as a 500. The feed's
            # HYPOTHESIS / CONFIRMED / UNDER_REVISE / DENIED tabs therefore
            # rendered "NO ACTIVE SCENARIOS FOUND" every time, whatever the
            # table held; only the unfiltered "all" tab ever worked.
            query += f" WHERE lower(status) = lower(${len(params)})"
        params.append(limit)
        query += f" ORDER BY created_at DESC LIMIT ${len(params)}"
        
        return await db.query(query, *params)
    except Exception as e:
        logger.error(f"Error fetching scenarios: {e}")
        raise HTTPException(status_code=500, detail="Database query failed")


@router.post(
    "/scenarios/request",
    status_code=202,
    dependencies=[Depends(require_role(Role.ANALYST)), Depends(require_pro("scenarios"))],
)
async def request_scenario(body: ScenarioRequest, request: Request, redis = Depends(get_redis_client)) -> Dict[str, Any]:
    """Queue a scenario on a development a person names ("a ceasefire in
    Ukraine"), with optional tickers to tie it to. The reasoning service writes
    the hypotheses -- outcomes, likelihoods, what would confirm or deny each --
    and the result is read back from GET /scenarios/request/{request_id}."""
    identity = str(getattr(request.state, "identity", "anonymous"))
    if not await check_rate_limit(redis, f"scenario_req:{identity}", max_tokens=5, refill_rate_per_sec=1.0 / 60.0):
        raise HTTPException(status_code=429, detail="Scenario request rate limit exceeded; try again shortly.")
    raw = getattr(redis, "raw", redis)
    if int(await raw.llen(sr.REQUESTS_KEY) or 0) >= sr.MAX_PENDING:
        raise HTTPException(status_code=429, detail="Too many scenario requests pending; try again shortly.")
    rec = sr.queued(body, identity)
    await raw.set(sr.RESULT_KEY.format(request_id=rec["request_id"]), json.dumps({"status": "queued", **rec}),
                  ex=sr.RESULT_TTL_SEC)
    await raw.lpush(sr.REQUESTS_KEY, json.dumps(rec))
    return {"request_id": rec["request_id"], "status": "queued"}


@router.get("/scenarios/request/{request_id}", dependencies=[Depends(require_pro("scenarios"))])
async def scenario_request_status(request_id: str, request: Request, redis = Depends(get_redis_client)) -> Dict[str, Any]:
    """queued, running, done (with scenario_id and headline) or failed."""
    raw = getattr(redis, "raw", redis)
    blob = await raw.get(sr.RESULT_KEY.format(request_id=request_id))
    if not blob:
        raise HTTPException(status_code=404, detail="No such scenario request.")
    record = json.loads(blob)
    owner = str(record.get("requested_by") or "")
    if owner and owner != str(getattr(request.state, "identity", "anonymous"))[:80] \
            and not has_role_permission(getattr(request.state, "role", Role.VIEWER), Role.ANALYST):
        raise HTTPException(status_code=404, detail="No such scenario request.")      # as if it did not exist
    return record


@router.get("/scenarios/{scenario_id}/provenance", dependencies=[Depends(require_role(Role.VIEWER)), Depends(require_pro("scenarios"))])
async def get_scenario_provenance(scenario_id: str, db = Depends(get_db_optional)) -> Dict[str, Any]:
    """Sentence-level evidence provenance (`scenario_trails`) and vol-adjusted move base rates (`scenario_claims`)."""
    if db is None:
        raise HTTPException(status_code=503, detail="Scenario provenance is temporarily unavailable.")
    try:
        sid = str(uuid.UUID(scenario_id))
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid scenario_id.")

    trail_doc: Any = None
    claims: list[Dict[str, Any]] = []
    unavailable: list[str] = []

    try:
        trow = await db.query_one("SELECT trail, created_at FROM scenario_trails WHERE scenario_id = $1::uuid", sid)
        if trow:
            raw_trail = trow.get("trail")
            trail_doc = json.loads(raw_trail) if isinstance(raw_trail, str) else raw_trail
    except Exception as exc:
        swallowed("api.scenarios.provenance.trail", exc, logger)
        unavailable.append("scenario_trails")

    try:
        crows = await db.query(
            """
            SELECT n, hypothesis, polarity, ticker, text, status, observed,
                   move_chance, move_chance_plain, sessions, base_day, decided_on
            FROM scenario_claims
            WHERE scenario_id = $1::uuid
            ORDER BY hypothesis, n
            LIMIT 40
            """,
            sid,
        ) or []
        for r in crows:
            d = dict(r)
            claims.append({
                "n": int(d["n"]),
                "hypothesis": int(d["hypothesis"]),
                "polarity": str(d.get("polarity") or ""),
                "ticker": d.get("ticker"),
                "text": str(d.get("text") or ""),
                "status": str(d.get("status") or "open"),
                "observed": float(d["observed"]) if d.get("observed") is not None else None,
                "move_chance": float(d["move_chance"]) if d.get("move_chance") is not None else None,
                "move_chance_plain": float(d["move_chance_plain"]) if d.get("move_chance_plain") is not None else None,
                "sessions": int(d["sessions"]) if d.get("sessions") is not None else None,
                "base_day": d["base_day"].isoformat() if hasattr(d.get("base_day"), "isoformat") else d.get("base_day"),
                "decided_on": d["decided_on"].isoformat() if hasattr(d.get("decided_on"), "isoformat") else d.get("decided_on"),
            })
    except Exception as exc:
        swallowed("api.scenarios.provenance.claims", exc, logger)
        unavailable.append("scenario_claims")

    return {"scenario_id": sid, "trail": trail_doc, "claims": claims, "unavailable": unavailable}


@router.get("/scenarios/{scenario_id}/record", dependencies=[Depends(require_pro("scenarios"))])
async def scenario_record_of(scenario_id: uuid.UUID, db = Depends(get_db)) -> Dict[str, Any]:
    """What one scenario predicted, what has happened since, how often each move happens by itself, and the evidence its statements
    stand on (shared/utils/scenario_record.py). Each prediction is shown by itself; there is no total."""
    sid = str(scenario_id)
    try:
        found = await db.query(scenario_record.SCENARIO_SQL, sid)
        if not found:
            raise HTTPException(status_code=404, detail="No such scenario.")
        claims = await db.query(scenario_record.CLAIMS_SQL, sid) or []
        trail = await db.query(scenario_record.TRAIL_SQL, sid) or []
        later = [{**dict(r), "rule_name": shown(str(r["rule_name"] or ""))} for r in await db.query(scenario_record.LATER_SQL, sid) or []]
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Error fetching the record of scenario %s: %s", sid, e)
        raise HTTPException(status_code=500, detail="Database query failed")
    return scenario_record.build(found[0], claims, trail[0]["trail"] if trail else None, later)


@router.get("/case/{ticker}")
async def get_case_file(ticker: str, redis = Depends(get_redis_client)) -> Dict[str, Any]:
    """The stock's case file: the facts agents share, each with an id, a kind,
    a source and when it was true (shared/utils/case_file.py)."""
    from shared.utils.case_file import CASE_KEY, readable
    raw = getattr(redis, "raw", redis)
    blob = await raw.get(CASE_KEY.format(ticker=ticker.strip().upper()))
    if not blob:
        raise HTTPException(status_code=404, detail="No case file for this ticker (built for the book, alerts and strong headline reads).")
    return readable(json.loads(blob))


@router.get("/correlations")
async def get_correlations(
    limit: int = Query(50, le=500),
    min_tier: int = Query(1, description="Minimum alert tier (1=WATCH, 2=ALERT, 3=INTEL)"),
    db = Depends(get_db),
    redis = Depends(get_redis_client)
):
    """Fetch raw correlation clusters before AI scenario generation, including dynamic LLM stock correlations & sympathy movers."""
    results = []
    
    # 1. Fetch dynamic StockCorrelationAgent discoveries from Redis
    try:
        if hasattr(redis, "raw"):
            # SCAN, and stop at the number actually used.
            #
            # This called KEYS -- blocking the single-threaded server across the
            # whole keyspace -- and then used `keys[:20]`. The other n-20 were
            # fetched from the server and discarded, on an HTTP route any
            # caller can hit.
            keys = []
            async for k in redis.raw.scan_iter(
                match="sentinel:correlations:stock:*", count=100
            ):
                keys.append(k)
                if len(keys) >= 20:
                    break
            if keys:
                raw_vals = await redis.raw.mget(keys)
                for rv in raw_vals:
                    if rv:
                        try:
                            c_item = json.loads(rv)
                            ass = c_item.get("assessment", {})
                            macro = ass.get("macro_asset", "MACRO")
                            equity = ass.get("equity_ticker", "EQUITY")
                            ctype = ass.get("correlation_type", "STOCK_CORRELATION")
                            chan = ass.get("transmission_channel", "")
                            rat = ass.get("agentic_rationale", "")
                            sym_movers = ass.get("sympathy_movers", [])

                            sym_text = ""
                            if sym_movers:
                                sym_str_list = [f"{sm.get('ticker')} ({sm.get('relationship', 'SYMPATHY')})" for sm in sym_movers]
                                sym_text = f" | Sympathy Movers: {', '.join(sym_str_list)}"

                            # Whether any relationship was measured, carried
                            # through rather than dropped.
                            #
                            # The agent stamps `covariance_measured` on every
                            # assessment so that "a reader, a consumer and the
                            # graph writer all see the same thing". This route
                            # dropped it, so a model's hypothesis about NQ=F and
                            # MSFT -- written when the graph held no measured
                            # link between them -- was listed here as a
                            # correlation beside the measured ones, in the same
                            # shape. It also invented a conviction of 0.8 when
                            # none was given, and ignored `min_tier`.
                            measured = bool(ass.get("covariance_measured"))
                            tier = 2 if ass.get("impact_severity") in ("MODERATE", "SEVERE") else 1
                            if tier < min_tier:
                                continue
                            conviction = ass.get("conviction")
                            results.append({
                                "correlation_id": f"corr_stock_{macro}_{equity}",
                                "rule_name": (
                                    f"StockCorrelationAgent: {macro} / {equity} ({ctype})"
                                    + ("" if measured else " -- hypothesis, no measured relationship")
                                ),
                                "covariance_measured": measured,
                                "detected_covariance": ass.get("detected_covariance") if measured else None,
                                "alert_tier": tier,
                                "detected_at": c_item.get("created_at") or ass.get("detected_at"),
                                "description": f"{rat} Transmitting via {chan}.{sym_text}",
                                "tags": ["STOCK_CORRELATION", macro, equity, "LLM_AGENTIC"]
                                        + ([] if measured else ["UNMEASURED"]),
                                "evidence_trail": [
                                    {
                                        "agent_name": "StockCorrelationAgent",
                                        "direction": ctype,
                                        "conviction": conviction,
                                        "score": conviction,
                                        "weight": 1.5,
                                    }
                                ]
                            })
                        except Exception as parse_err:
                            logger.debug(f"Redis stock correlation parse bypass: {parse_err}")
    except Exception as re:
        logger.debug(f"Redis stock correlations fetch bypass: {re}")

    # 2. Query TimescaleDB correlations table
    try:
        rows = await db.query("""
            SELECT correlation_id, rule_id, rule_name, alert_tier, detected_at, description, tags, metrics_summary, primary_entity_id
            FROM correlations 
            WHERE alert_tier >= $1 
            ORDER BY detected_at DESC LIMIT $2
        """, min_tier, limit)

        with_bars: set = set()
        try:
            ids = sf.candidate_ids(r.get("primary_entity_id") for r in rows)
            if ids:
                with_bars = {str(b["ticker"]).upper() for b in await db.query(
                    "SELECT DISTINCT ticker FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= CURRENT_DATE - $2::int", ids, sf.SESSIONS_WINDOW_DAYS) or []}
        except Exception as exc:
            swallowed("api_gateway.correlations.is_security", exc, logger)

        grades, grades_readable, chance = await _records.tables(db, redis)
        for r in rows:
            item = dict(r)
            item["record"] = alert_record(grades, chance, item.get("rule_name"), item.get("rule_id"), item.get("primary_entity_id"), grades_readable)
            item["is_security"] = sf.is_security(item.get("primary_entity_id"), with_bars)
            item["rule_family"] = rule_family(str(item.get("rule_name") or "")) or None
            if (title := shown(str(item.get("rule_name") or ""))) != str(item.get("rule_name") or ""):
                item["title"] = title
            item["description"] = shown(str(item.get("description") or ""))
            # It read correlations.scenario, which nothing writes (30 Nov 2026), so a stored cluster never had a trail. The events behind a
            # scenario are in its research pack now.
            item["evidence_trail"] = item.get("evidence_trail") or []
            metrics = item.pop("metrics_summary", None)
            item["plain_read"] = (metrics or {}).get("plain_read") if isinstance(metrics, dict) else None
            item["support"] = cites.support(metrics)
            item.update(divergence_view(metrics))

            # Explicit field allowlist rather than spreading the row: the query
            # selects from `correlations`, and a schema change there would
            # otherwise silently start shipping new columns to the client.
            results.append(to_dto(item, fields=CORRELATION_FIELDS))

        return results[:limit]
    except Exception as e:
        logger.error(f"Failed to fetch correlations: {e}")
        return results[:limit]


@router.get("/correlations/{correlation_id}/evidence")
async def get_correlation_evidence(correlation_id: uuid.UUID, db = Depends(get_db)) -> Dict[str, Any]:
    """The events one alert cites, each with its source, time, link and distance from the trigger, or marked as no longer stored
    (shared/utils/alert_citations.py)."""
    try:
        alert = await db.query_one(_CITING_SQL, str(correlation_id))
        ids = cites.cited_ids(alert) if alert else []
        at = (cites.moment(alert["detected_at"]) if alert else None) or datetime.now(timezone.utc)
        sql = _CITED_ALERTS_SQL if alert and cites.cites_alerts(alert) else _CITED_SQL
        rows = await db.query(sql, ids, at - cites.LOOKBACK, at + cites.LOOKAHEAD) if ids else []
        if sql == _CITED_ALERTS_SQL:
            rows = [{**dict(r), "headline": shown(str(r["headline"] or "")), "summary": shown(str(r["summary"] or ""))} for r in rows or []]
    except Exception as exc:
        # An alert whose events could not be read is not an alert without evidence.
        swallowed("api_gateway.correlations.evidence", exc, logger)
        raise HTTPException(status_code=503, detail="The alert's evidence could not be read.")
    if not alert:
        raise HTTPException(status_code=404, detail="No such stored alert.")
    return cites.opened(alert, rows or [])


def no_financial_advice(reason: str) -> dict:
    """What /financial/advice says when no advisor has written a brief.

    This returned a fixed trade plan -- NVDA BUY at 219.16, target 242, stop
    208.50, conviction 0.88, a 6.8% Kelly allocation, Sharpe 2.45 -- stamped
    with the current time. Nothing in the platform writes the advice key, so
    every operator always saw that plan, beside an Execute button, while the
    signal engine reported that no family had earned a trade. A recommendation
    that exists only as a literal is the noise a trading system must not raise.
    """
    from datetime import datetime, timezone
    return {
        "agent": "FinancialAdvisorAgent",
        "available": False,
        "reason": reason,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "brief": None,
    }


@router.get("/financial/advice")
async def get_financial_advice(redis = Depends(get_redis_client)):
    """Fetch the latest AI Financial Advisor advice and portfolio sizing recommendations."""
    try:
        raw_advice = await redis.raw.get("sentinel:financial:advice:latest")
        if not raw_advice:
            return no_financial_advice("No advisor brief has been produced.")
        return json.loads(raw_advice)
    except Exception as e:
        logger.error(f"Failed to fetch financial advice: {e}")
        return no_financial_advice("The advice store could not be read.")

def get_execution_broker(redis_client=None) -> BrokerInterface:
    """Returns the live broker only when execution is explicitly enabled.

    Credentials alone must not route orders to a real venue. The same Alpaca key
    is used for market data -- the radar collector needs it for the tradable
    universe -- so selecting the live broker merely because a key exists meant
    configuring a data feed silently switched order execution from simulation to
    a real brokerage account. Live execution now requires ENABLE_LIVE_BROKER.

    The simulated case delegates to `shared.broker.get_broker`, which holds one
    paper book per process.

    It used to `return PaperBroker(initial_cash=100_000.0, ...)` -- a new book
    on every request. `shared.broker` grew a `_PAPER_BOOK` singleton precisely
    to stop that happening, and this second factory kept building its own, so
    the defect survived on the only order path any UI component calls.

    Measured on the deployment before the change: an order for 10 AAPL returned
    EXECUTIVE_FILLED with a bracket, and `GET /portfolio/positions` returned
    zero positions with cash unchanged at 100,000. The operator was told a trade
    had executed and nothing anywhere had moved.
    """
    live_enabled = os.getenv("ENABLE_LIVE_BROKER", "").strip().lower() in ("1", "true", "yes", "on")
    alpaca_key = os.getenv("ALPACA_API_KEY")
    alpaca_secret = os.getenv("ALPACA_SECRET_KEY") or os.getenv("ALPACA_API_SECRET")
    if live_enabled and alpaca_key and alpaca_secret:
        # Paper-only policy (Section 21 D6a/D7a): live brokerage routing is
        # unconditionally refused by `shared.broker.get_broker` with
        # `LiveTradingNotArmed`; setting ALPACA_PAPER=false fails closed.
        paper = os.getenv("ALPACA_PAPER", "true").strip().lower() not in ("0", "false", "no", "off")
        if paper:
            logger.warning(
                "Alpaca paper broker execution ENABLED -- orders route to Alpaca paper, not the simulator."
            )
        else:
            logger.error(
                "ALPACA_PAPER=false requested on scenarios route -- refusing live brokerage routing (paper-only policy)."
            )
        return get_broker(
            broker_type="alpaca" if paper else "alpaca_live",
            redis_client=redis_client,
        )
    return get_broker(broker_type="paper", redis_client=redis_client)


class OrderExecutionRequest(BaseModel):
    ticker: str
    action: str
    order_type: Optional[str] = "Limit"
    entry_price: float
    target_price: float
    stop_loss: float
    position_size_usd: float
    kelly_allocation_pct: float


@router.post(
    "/trading/orders/execute",
    # Every other financial router gates on a role -- portfolio 5/5,
    # watchlists 4/4, filings 4/4, flags 4/4 -- and this, the only route that
    # reaches a broker, did not. An API key valid for reading a chart was
    # valid for placing a trade.
    #
    # ADMIN, matching `POST /portfolio/orders`, and for the reason already
    # written there: session cookies resolve to ANALYST by default, so gating
    # order entry at ANALYST makes every authenticated session an order-entry
    # principal. Two routes into the same venue answering differently is the
    # pattern this codebase has now found three times.
    dependencies=[Depends(require_role(Role.ADMIN))],
)
async def execute_trade_order(
    order: OrderExecutionRequest,
    request: Request,
    redis = Depends(get_redis_client),
    db = Depends(get_db_optional),
):
    """
    Paper Trading & Broker Execution Bridge.
    Routes order execution directly through the shared BrokerInterface (PaperBroker or AlpacaBroker).

    Carries the two guards its sibling route has always had and this one never
    did: the platform kill switch, and a durable audit entry recorded before
    anything reaches the venue.
    """
    actor = getattr(request.state, "identity", "trader")
    ledger = AuditLedger(redis_client=redis, db_client=db)

    # The kill switch stops order flow, or it stops nothing.
    #
    # `POST /portfolio/orders` refuses when `order_execution` is disabled, and
    # this route -- the one a person can actually reach from the UI -- did not
    # look at the flag at all. An emergency halt left the only reachable order
    # path wide open.
    flags = FeatureFlagManager(redis_client=redis)
    if not await flags.is_enabled("order_execution", ticker=order.ticker):
        logger.warning("Order rejected -- execution halted by kill switch (actor=%s).", actor)
        raise HTTPException(
            status_code=423,
            detail="Order rejected: trade execution is currently halted by the "
                   "platform kill switch.",
        )

    try:
        broker = get_execution_broker(redis_client=redis)
    except LiveTradingNotArmed as e:
        logger.error("Order rejected -- live venue not armed: %s", e)
        raise HTTPException(
            status_code=503,
            detail="Order rejected: a live trading venue is configured but not "
                   "armed. No order was placed.",
        )
    side = OrderSide.BUY if order.action.upper() == "BUY" else OrderSide.SELL
    order_type = OrderType.LIMIT if (order.order_type or "").upper() == "LIMIT" else OrderType.MARKET

    # An entry price is required, not defaulted.
    #
    # This read `max(0.01, order.entry_price)`, written to avoid a division by
    # zero. A zero entry price therefore divided the position by a penny: a
    # $2,000 Kelly-sized position became an order for 200,000 shares, and the
    # `shares < 1` check below is satisfied more comfortably the worse the
    # input gets. The quant engine does publish zero entry prices, so this was
    # reachable from the UI with one click.
    if not math.isfinite(order.entry_price) or order.entry_price <= 0:
        raise HTTPException(
            status_code=400,
            detail=(
                f"entry_price must be a positive number; got {order.entry_price}. "
                f"No order was submitted for {order.ticker}."
            ),
        )
    if not math.isfinite(order.position_size_usd) or order.position_size_usd <= 0:
        raise HTTPException(
            status_code=400,
            detail=f"position_size_usd must be positive; got {order.position_size_usd}.",
        )

    # Whole shares: a protected order is submitted as a bracket, and brackets
    # are rejected on fractional quantities. Rounding to 2dp produced orders the
    # venue would not accept.
    shares = float(int(order.position_size_usd / order.entry_price))
    if shares < 1:
        raise HTTPException(
            status_code=400,
            detail=(
                f"position_size_usd {order.position_size_usd} buys less than one share of "
                f"{order.ticker} at {order.entry_price}. Increase the position size."
            ),
        )
    max_risk = round(shares * abs(order.entry_price - order.stop_loss), 2)
    max_reward = round(shares * abs(order.target_price - order.entry_price), 2)
    client_oid = f"sentinel_order_{order.ticker.lower()}_{int(time.time())}"

    # Intent, recorded durably BEFORE execution.
    #
    # The interface tells every operator that "every order submission ... is
    # immutably recorded in a SHA-256 hash-chained ledger". This route wrote
    # nothing, and it is the only order path the UI has -- so that sentence was
    # false for every trade a person could place. An executed-but-unaudited
    # trade is not a recoverable state; a rejected order is.
    try:
        await ledger.record_entry(
            actor=actor,
            action=f"SUBMIT_{side.value}_ORDER",
            resource_type="ORDER",
            resource_id=client_oid,
            details={
                "symbol": order.ticker.upper(),
                "shares": shares,
                "side": side.value,
                "order_type": order_type.value,
                "entry_price": order.entry_price,
                "stop_loss": order.stop_loss,
                "target_price": order.target_price,
                "position_size_usd": order.position_size_usd,
                "kelly_allocation_pct": order.kelly_allocation_pct,
                "phase": "intent",
            },
        )
    except AuditLedgerUnavailable as e:
        logger.error("Refusing order execution -- audit ledger unavailable: %s", e)
        raise HTTPException(
            status_code=503,
            detail="Order rejected: the audit ledger is unavailable, so this "
                   "execution cannot be recorded. No order was placed.",
        )

    try:
        executed_order = await broker.submit_order(
            symbol=order.ticker,
            qty=shares,
            side=side,
            order_type=order_type,
            limit_price=order.entry_price if order_type == OrderType.LIMIT else None,
            stop_price=order.stop_loss,
            # The profit target was previously echoed back in the response but
            # never sent to the broker, so a filled position had no exit.
            take_profit_price=order.target_price,
            estimated_market_price=order.entry_price,
            client_order_id=client_oid,
        )

        fill_price = executed_order.filled_avg_price or order.entry_price
        broker_label = "Alpaca Broker API v2" if isinstance(broker, AlpacaBroker) else "Sentinel PaperBroker"

        # The outcome. The trade has already happened by now, so a ledger
        # failure here is logged loudly and cannot un-place the order.
        try:
            await ledger.record_entry(
                actor=actor,
                action=f"EXECUTE_{side.value}_ORDER",
                resource_type="ORDER",
                resource_id=executed_order.order_id or client_oid,
                details={
                    "symbol": executed_order.symbol,
                    "shares": executed_order.filled_qty or executed_order.qty,
                    "side": side.value,
                    "status": executed_order.status.value,
                    "filled_avg_price": executed_order.filled_avg_price,
                    "bracket_submitted": executed_order.is_bracket,
                    "phase": "execution",
                },
            )
        except AuditLedgerUnavailable as e:
            logger.critical(
                "EXECUTED ORDER %s IS UNAUDITED -- ledger write failed after execution: %s",
                executed_order.order_id, e,
            )

        return {
            "status": "EXECUTIVE_FILLED" if executed_order.status == OrderStatus.FILLED else "SUBMITTED",
            "order_id": executed_order.order_id or executed_order.client_order_id,
            "ticker": executed_order.symbol,
            "action": executed_order.side.value.upper(),
            "units": executed_order.filled_qty or executed_order.qty,
            "notional_usd": round(fill_price * shares, 2),
            "entry_price": fill_price,
            # Report what the broker actually accepted, not what was requested.
            "target_price": executed_order.take_profit_price,
            "stop_loss": executed_order.stop_price,
            "bracket_submitted": executed_order.is_bracket,
            "max_risk_usd": max_risk,
            "max_reward_usd": max_reward,
            "kelly_pct": order.kelly_allocation_pct,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "broker": broker_label,
        }
    except Exception as e:
        logger.error(f"Broker order execution failed for {order.ticker}: {e}")
        raise HTTPException(status_code=400, detail=f"Broker execution failed: {str(e)}")