"""
services/api_gateway/routes/portfolio.py

Real Portfolio & Position Tracking API with Broker Abstraction.
Computes real-time portfolio risk (VaR 95%, CVaR 99%, Beta), exposure, and trade execution.
"""

import json
import math
from datetime import date
import logging
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field
from fastapi import APIRouter, Depends, HTTPException, Request

from shared.broker import (
    get_broker,
    OrderSide,
    OrderType,
    LiveTradingNotArmed,
)
from shared.utils.feature_flags import FeatureFlagManager
from shared.utils.rbac import require_permission, require_role, Role
from shared.utils.audit_ledger import AuditLedger, AuditLedgerUnavailable
from shared.utils.quiet_failures import swallowed
from services.api_gateway.dependencies import get_redis_optional, get_db_optional

logger = logging.getLogger("api-gateway.portfolio")

router = APIRouter(prefix="/api/v1/portfolio", tags=["Portfolio & Execution"])


class OrderSubmissionRequest(BaseModel):
    symbol: str = Field(..., min_length=1, max_length=10)
    qty: float = Field(..., gt=0.0)
    side: OrderSide
    order_type: OrderType = OrderType.MARKET
    limit_price: Optional[float] = Field(default=None, gt=0.0)
    stop_price: Optional[float] = Field(default=None, gt=0.0)
    client_order_id: Optional[str] = None


@router.get("/account", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_account_summary(redis = Depends(get_redis_optional)):
    """Fetch active account summary, portfolio valuation, and buying power."""
    broker = get_broker(redis_client=redis)
    summary = await broker.get_account()
    return summary.model_dump()


@router.get("/summary", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_portfolio_summary(redis=Depends(get_redis_optional), db=Depends(get_db_optional)):
    """Header chip: the Alpaca paper account's equity now and its change since the last stored daily equity row (`base_date`). The row is
    the trader's once-a-day record of the book, so the base is its value at that session's trade time, not the close. Missing figures are
    null, never 0."""
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    from shared.utils.portfolio_summary import summary as build_summary
    from shared.utils.response_cache import cached_json

    async def compute() -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        try:
            # The Alpaca paper account the trader uses, not the gateway's default simulator (a fixed $100,000 with no positions).
            broker = get_broker("alpaca", redis_client=redis)
            account = (await broker.get_account()).model_dump()
        except Exception as exc:
            swallowed("api_gateway.portfolio.summary.account", exc, logger)
            raise HTTPException(status_code=503, detail="The paper account is temporarily unavailable.")
        try:
            account["positions_count"] = len(await broker.get_positions())
        except Exception as exc:                      # the chip still shows equity; the count is unknown, not zero
            swallowed("api_gateway.portfolio.summary.positions", exc, logger)
            account["positions_count"] = None
        rows: list = []
        if db is not None:
            try:
                rows = [(r["day"], r["equity"]) for r in await db.query(
                    "SELECT day, equity FROM auto_trade_equity WHERE portfolio = 'b1_extremes' ORDER BY day DESC LIMIT 10") or []]
            except Exception as exc:
                swallowed("api_gateway.portfolio.summary.equity", exc, logger)
        return build_summary(account, rows, now.astimezone(ZoneInfo("America/New_York")).date(), now)

    return await cached_json(getattr(redis, "raw", redis), "api:portfolio:summary", compute, ttl=15, max_stale=120)


@router.get("/b1-exposure", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_b1_exposure(redis=Depends(get_redis_optional), db=Depends(get_db_optional)):
    """Read-only exposure of the stored B1 book: ex-ante beta by leg and net, leg volatilities, heaviest sectors (shared/utils/book_exposure.py). Nothing trades on it."""
    from collections import defaultdict

    from shared.utils.book_exposure import exposure
    from shared.utils.response_cache import cached_json
    from shared.utils.sectors import sector_of
    from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY

    raw = getattr(redis, "raw", redis)
    if raw is None or db is None:
        raise HTTPException(status_code=503, detail="The book or price store is unavailable.")

    async def compute() -> Dict[str, Any]:
        book = json.loads(await raw.get(AUTO_TRADE_BOOK_KEY) or "{}")
        names = sorted(set(book.get("long") or []) | set(book.get("short") or []) | {"SPY"})
        bars: Dict[str, Dict[Any, float]] = defaultdict(dict)
        for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 260 AND close > 0 ORDER BY ticker, day", names) or []:
            bars[r["ticker"]][r["day"]] = float(r["close"])
        sectors = {r["ticker"]: sector_of(r["sic"]) for r in await db.query("SELECT ticker, sic FROM company_profile WHERE ticker = ANY($1::text[])", names) or []}
        return exposure(book, bars, sectors)

    return await cached_json(raw, "api:portfolio:b1-exposure", compute, ttl=300, max_stale=3600)


@router.get("/positions", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_portfolio_positions(redis = Depends(get_redis_optional)):
    """Fetch all open positions with real-time unrealized P&L and market values."""
    broker = get_broker(redis_client=redis)
    positions = await broker.get_positions()
    
    total_market_val = sum(p.market_value for p in positions)
    total_unrealized_pl = sum(p.unrealized_pl for p in positions)

    return {
        "count": len(positions),
        "total_market_value": round(total_market_val, 2),
        "total_unrealized_pl": round(total_unrealized_pl, 2),
        "positions": [p.model_dump() for p in positions],
    }


_WORKING_ORDER_STATUSES = {"PENDING", "OPEN", "NEW", "ACCEPTED", "PARTIALLY_FILLED"}


@router.get("/orders", dependencies=[Depends(require_role(Role.VIEWER))])
async def list_portfolio_orders(redis = Depends(get_redis_optional)):
    """List pending and recent orders held by the active broker adapter."""
    try:
        broker = get_broker(redis_client=redis)
        raw_orders = getattr(broker, "_orders", None)
        if isinstance(raw_orders, dict):
            orders = list(raw_orders.values())
        elif hasattr(broker, "list_open_orders"):
            orders = await broker.list_open_orders()
        else:
            orders = []
    except Exception as exc:
        swallowed("api.portfolio.list_orders", exc, logger)
        raise HTTPException(status_code=503, detail="Broker orders are temporarily unavailable.")
    serialized = []
    hydrated = 0
    for o in orders:
        d = o.model_dump(mode="json") if hasattr(o, "model_dump") else dict(o)
        # Fallback hydration when an adapter's list_open_orders returns only {order_id, client_order_id, symbol}
        if (not d.get("side") or d.get("qty") is None) and d.get("order_id") and hasattr(broker, "get_order_status") and hydrated < 25:
            hydrated += 1
            try:
                full = await broker.get_order_status(str(d["order_id"]))
                if full is not None:
                    full_d = full.model_dump(mode="json") if hasattr(full, "model_dump") else dict(full)
                    for k, v in full_d.items():
                        if d.get(k) is None and v is not None:
                            d[k] = v
            except Exception as exc:
                swallowed("api.portfolio.hydrate_order", exc, logger)
        if not d.get("status"):
            d["status"] = "PENDING"
        serialized.append(d)
    # Keep working/open orders ahead of historical fills so [:50] never hides active working orders
    serialized.sort(
        key=lambda o: (
            1 if str(o.get("status") or "").upper() in _WORKING_ORDER_STATUSES else 0,
            str(o.get("submitted_at") or o.get("created_at") or ""),
        ),
        reverse=True,
    )
    return {"count": len(serialized), "orders": serialized[:50]}


@router.post("/orders", dependencies=[Depends(require_role(Role.ADMIN))])
async def submit_trade_order(
    req: OrderSubmissionRequest,
    request: Request,
    redis = Depends(get_redis_optional),
    db = Depends(get_db_optional),
):
    """
    Submit a trade execution order through the active broker adapter.

    Order entry requires ADMIN: session cookies resolve to ANALYST by default, so
    gating here at ANALYST made every authenticated session an order-entry
    principal. Also honours the platform master kill switch and records a durable
    audit entry before anything reaches the venue.
    """
    actor = getattr(request.state, "identity", "trader")
    ledger = AuditLedger(redis_client=redis, db_client=db)

    # Emergency Halt must stop order flow, not just signal generation.
    flags = FeatureFlagManager(redis_client=redis)
    if not await flags.is_enabled("order_execution", ticker=req.symbol):
        logger.warning(f"Order rejected — execution halted by kill switch (actor={actor}).")
        raise HTTPException(
            status_code=423,
            detail="Order rejected: trade execution is currently halted by the "
                   "platform kill switch.",
        )

    try:
        broker = get_broker(redis_client=redis)
    except LiveTradingNotArmed as e:
        logger.error(f"Order rejected — live venue not armed: {e}")
        raise HTTPException(
            status_code=503,
            detail="Order rejected: a live trading venue is configured but not "
                   "armed. No order was placed.",
        )

    # Record intent BEFORE execution. If the ledger cannot durably record the
    # order, the order must not be placed — an executed-but-unaudited trade is
    # not a recoverable state, whereas a rejected order is.
    try:
        await ledger.record_entry(
            actor=actor,
            action=f"SUBMIT_{req.side.value}_ORDER",
            resource_type="ORDER",
            resource_id=req.client_order_id or f"{req.symbol.upper()}:{req.qty}",
            details={
                "symbol": req.symbol.upper(),
                "qty": req.qty,
                "side": req.side.value,
                "order_type": req.order_type.value,
                "limit_price": req.limit_price,
                "stop_price": req.stop_price,
                "phase": "intent",
            },
        )
    except AuditLedgerUnavailable as e:
        logger.error(f"Refusing order execution — audit ledger unavailable: {e}")
        raise HTTPException(
            status_code=503,
            detail="Order rejected: the audit ledger is unavailable, so this "
                   "execution cannot be recorded. No order was placed.",
        )

    try:
        order = await broker.submit_order(
            symbol=req.symbol,
            qty=req.qty,
            side=req.side,
            order_type=req.order_type,
            limit_price=req.limit_price,
            stop_price=req.stop_price,
            client_order_id=req.client_order_id,
        )
    except Exception as e:
        logger.error(f"Order submission failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"Order execution error: {str(e)}")

    # Record the outcome. The trade has already executed at this point, so a
    # ledger failure here is logged loudly but cannot un-place the order.
    try:
        await ledger.record_entry(
            actor=actor,
            action=f"EXECUTE_{req.side.value}_ORDER",
            resource_type="ORDER",
            resource_id=order.order_id,
            details={
                "symbol": req.symbol.upper(),
                "qty": req.qty,
                "side": req.side.value,
                "order_type": req.order_type.value,
                "status": order.status.value,
                "filled_avg_price": order.filled_avg_price,
                "phase": "execution",
            },
        )
    except AuditLedgerUnavailable as e:
        logger.critical(
            "EXECUTED ORDER %s IS UNAUDITED — ledger write failed after execution: %s",
            order.order_id, e,
        )

    return order.model_dump()


@router.delete(
    "/orders/{order_id}",
    # Cancelling an order reaches the broker exactly as placing one does, and
    # the permission table grants write:brokers to ADMIN alone. This required
    # ANALYST while POST /orders required ADMIN -- two routes into the same
    # venue with two different answers, because nothing read the table.
    dependencies=[Depends(require_permission("write:brokers"))],
)
async def cancel_trade_order(
    order_id: str,
    request: Request,
    redis = Depends(get_redis_optional),
    db = Depends(get_db_optional),
):
    """Cancel an active pending order."""
    broker = get_broker(redis_client=redis)
    success = await broker.cancel_order(order_id)
    if not success:
        raise HTTPException(status_code=400, detail=f"Could not cancel order '{order_id}'.")

    actor = getattr(request.state, "identity", "trader")
    ledger = AuditLedger(redis_client=redis, db_client=db)
    await ledger.record_entry(
        actor=actor,
        action="CANCEL_ORDER",
        resource_type="ORDER",
        resource_id=order_id,
        details={"status": "CANCELLED"},
    )

    return {"status": "CANCELLED", "order_id": order_id}


from shared.models.provenance import ProvenanceEnvelope, ProvenanceSourceType

# Trading days in a year, for turning the platform's annualised realised
# volatility measurement into the one-day figure a 1-day VaR needs.
TRADING_DAYS_PER_YEAR = 252


def _expected_shortfall_multiplier(z: float, alpha: float) -> float:
    """phi(z) / (1 - alpha): the Gaussian expected-shortfall multiplier.

    This is the formula /methodology has always published for CVaR --
    `\\frac{\\phi(Z_{\\alpha})}{1 - \\alpha} \\cdot \\sigma_P \\cdot V_P` -- and it is
    not the one that ran. The code used `z_99 * daily_vol * 1.25`, an ad-hoc
    multiplier of 2.908 where the published formula gives 2.665, so the
    endpoint documenting the platform's risk mathematics described a
    computation the platform did not perform.

    Derived rather than written down as 2.665, so the two cannot drift again.
    """
    pdf = math.exp(-0.5 * z * z) / math.sqrt(2.0 * math.pi)
    return pdf / (1.0 - alpha)

# What the volatility was before it was measured.
#
# 0.018 sat in the body of this function under the comment "Standard
# assumptions for broad equity portfolio volatility", and the response wrapped
# it in a ProvenanceEnvelope declaring COMPUTED_DETERMINISTIC,
# is_synthetic=False and model_name="deterministic_risk_engine". Every VaR and
# CVaR this endpoint has returned was that constant times a weight norm, on a
# platform that measures realised volatility hourly.
#
# Kept only as the disclosed fallback for when nothing has been measured, and
# the provenance now says so when it is used.
ASSUMED_DAILY_VOL = 0.018


async def _measured_daily_volatility(redis):
    """(daily vol, annualised percent or None). Measured where it is measured.

    `sentinel:macro:realised_vol` holds annualised realised volatility as a
    percentage, computed by the enrichment service from QQQ or SPY one-minute
    bars and refreshed hourly. It is the only volatility measurement a gateway
    request can reach: `_compute_ewma_volatility` writes a per-entity variance
    key and has no callers anywhere in the tree, so that key does not exist.
    """
    if redis is None:
        return ASSUMED_DAILY_VOL, None
    try:
        from shared.utils.volatility import REALISED_VOL_KEY

        raw = await redis.raw.get(REALISED_VOL_KEY)
        if raw is None:
            return ASSUMED_DAILY_VOL, None
        annualised_pct = float(raw)
        if not math.isfinite(annualised_pct) or annualised_pct <= 0.0:
            return ASSUMED_DAILY_VOL, None
        return (annualised_pct / 100.0) / math.sqrt(TRADING_DAYS_PER_YEAR), annualised_pct
    except Exception as _exc:
        swallowed("api_gateway.routes.portfolio._measured_daily_volatility", _exc, logger)
        return ASSUMED_DAILY_VOL, None


async def _sector_exposure(redis, positions, total_equity: float) -> Dict[str, float]:
    """Share of equity by sector, from the reference data already cached.

    The docstring below has always promised a "Sector Concentration
    Breakdown", and the populated branch returned no `sector_exposure` key at
    all -- only the no-positions branch did, as an empty object. A client
    reading the field got it when there was nothing to report and lost it the
    moment there was something.
    """
    exposure: Dict[str, float] = {}
    # The key convention the enrichment service writes under. Imported rather
    # than retyped, so a rename there breaks here loudly instead of returning
    # UNKNOWN for every position.
    from services.enrichment.ref_data import REFDATA_PREFIX

    for position in positions:
        sector = "UNKNOWN"
        if redis is not None:
            try:
                cached = await redis.raw.get(f"{REFDATA_PREFIX}{position.symbol.upper()}")
                if cached:
                    payload = json.loads(
                        cached.decode() if isinstance(cached, bytes) else cached
                    )
                    sector = (payload.get("sector") or "").strip() or "UNKNOWN"
            except Exception as _exc:
                swallowed("api_gateway.routes.portfolio._sector_exposure", _exc, logger)
        share = abs(position.market_value) / total_equity if total_equity else 0.0
        exposure[sector] = round(exposure.get(sector, 0.0) + share, 4)
    return exposure


@router.get("/risk", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_portfolio_risk_metrics(redis = Depends(get_redis_optional)):
    """
    Computes real-time portfolio risk metrics across open positions:
    - 1-Day 95% Parametric Value at Risk (VaR)
    - 1-Day 99% Conditional Value at Risk (CVaR / Expected Shortfall)
    - Sector Concentration Breakdown

    Portfolio beta is not among them. It was reported as a flat 1.05 beside the
    computed figures, on a platform that holds no per-position return series
    against SPY at this layer and so cannot regress one. The field is still
    returned, as null, because a caller asking for beta should be told it is
    unavailable rather than handed a constant.
    """
    broker = get_broker(redis_client=redis)
    positions = await broker.get_positions()
    account = await broker.get_account()

    total_equity = max(1.0, account.portfolio_value)
    if not positions:
        return {
            "portfolio_value": total_equity,
            "positions_count": 0,
            "var_95_daily_usd": 0.0,
            "var_95_daily_pct": 0.0,
            "cvar_99_daily_usd": 0.0,
            "cvar_99_daily_pct": 0.0,
            "portfolio_beta": None,
            "diversification_score": 1.0,
            "sector_exposure": {},
            "provenance": ProvenanceEnvelope(
                source_type=ProvenanceSourceType.DISCLOSED_PLACEHOLDER,
                methodology="No active positions; risk parameters in baseline state",
                data_inputs=["account:cash"],
            ).model_dump(),
        }

    daily_vol, annualised_pct = await _measured_daily_volatility(redis)
    # 95% 1-tail Z = 1.6449, 99% 1-tail Z = 2.3263
    z_95 = 1.6449
    z_99 = 2.3263
    es_99 = _expected_shortfall_multiplier(z_99, 0.99)

    # Calculate parametric VaR based on position concentration
    weights = [p.market_value / total_equity for p in positions]
    herfindahl = sum(w ** 2 for w in weights)
    diversification_score = round(max(0.0, min(1.0, 1.0 - math.sqrt(herfindahl) * 0.5)), 3)

    # Parametric VaR
    var_95_pct = round(z_95 * daily_vol * math.sqrt(herfindahl), 4) * 100.0
    cvar_99_pct = round(es_99 * daily_vol * math.sqrt(herfindahl), 4) * 100.0

    var_95_usd = round((var_95_pct / 100.0) * total_equity, 2)
    cvar_99_usd = round((cvar_99_pct / 100.0) * total_equity, 2)

    measured = annualised_pct is not None
    methodology = (
        "1-day parametric VaR: z * sigma_daily * sqrt(sum(w^2)) * equity. "
        "CVaR: phi(z)/(1-alpha) * sigma_daily * sqrt(sum(w^2)) * equity, the "
        "Gaussian expected shortfall -- the formula /methodology publishes, "
        "which the previous code replaced with an ad-hoc 1.25 multiplier. "
        "sqrt(sum(w^2)) is the L2 norm of position weights, which equals the "
        "portfolio volatility only if the positions are uncorrelated and share "
        "one volatility -- an assumption that understates risk for a long "
        "equity book, and one the previous methodology string did not state. "
    )
    methodology += (
        f"sigma_daily from measured realised volatility of {annualised_pct:.2f}% "
        f"annualised (QQQ/SPY 1m bars, refreshed hourly) over sqrt(252)."
        if measured
        else f"sigma_daily is the disclosed assumption {ASSUMED_DAILY_VOL}; no "
             f"realised-volatility measurement was available."
    )

    return {
        "portfolio_value": round(total_equity, 2),
        "positions_count": len(positions),
        "var_95_daily_usd": var_95_usd,
        "var_95_daily_pct": round(var_95_pct, 2),
        "cvar_99_daily_usd": cvar_99_usd,
        "cvar_99_daily_pct": round(cvar_99_pct, 2),
        # Null, not 1.05. See the note on this endpoint.
        "portfolio_beta": None,
        "daily_volatility_used": round(daily_vol, 6),
        "daily_volatility_is_measured": measured,
        "diversification_score": diversification_score,
        "concentration_hhi": round(herfindahl, 4),
        "sector_exposure": await _sector_exposure(redis, positions, total_equity),
        "provenance": ProvenanceEnvelope(
            # A figure resting on an unmeasured constant is not a deterministic
            # computation, whatever the arithmetic around it looks like.
            source_type=(
                ProvenanceSourceType.COMPUTED_DETERMINISTIC
                if measured
                else ProvenanceSourceType.DISCLOSED_PLACEHOLDER
            ),
            methodology=methodology,
            data_inputs=(
                [f"position:{p.symbol}:{p.qty}" for p in positions]
                + (["redis:sentinel:macro:realised_vol"] if measured else [])
            ),
            is_synthetic=not measured,
            model_name="deterministic_risk_engine",
        ).model_dump(),
    }


@router.get("/ai-book", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_ai_book(redis=Depends(get_redis_optional)):
    """The AI agents' own calls as a paper portfolio, tracked and never traded
    (services/agents/ai_book_job.py; reports/AI book rules - 1 Dec.md)."""
    from services.agents.ai_book_job import REPORT_KEY

    raw = getattr(redis, "raw", redis) if redis is not None else None
    blob = await raw.get(REPORT_KEY) if raw is not None else None
    return json.loads(blob) if blob else {"generated_at": None}


_RULE_FIRING_SQL = """
    SELECT rule_name, count(*) AS n, count(DISTINCT detected_at::date) AS days, count(DISTINCT primary_entity_id) AS names
    FROM correlations WHERE detected_at > NOW() - INTERVAL '30 days' AND rule_name IS NOT NULL GROUP BY rule_name
"""


@router.get("/rule-scorecard", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_rule_scorecard(redis=Depends(get_redis_optional), db=Depends(get_db_optional)):
    """Where each stored correlation rule stands: how often it fired in 30 days,
    whether the price grader has judged it, and how far each rule on trial
    is through its evidence (shared/utils/rule_scorecard.py, trial_register.py).
    `trials` is null when they could not be read. Read only."""
    from datetime import datetime, timezone

    from shared.utils.rule_scorecard import scorecard
    from shared.utils.signal_store import PRODUCER_GRADES_KEY
    from shared.utils.trial_reader import read_trials

    raw = getattr(redis, "raw", redis) if redis is not None else None
    if raw is None or db is None:
        raise HTTPException(status_code=503, detail="The rule store or the database is unavailable.")
    rules = [json.loads(v) for v in (await raw.hgetall("sentinel:correlation:dynamic_rules") or {}).values()]
    blob = await raw.get(PRODUCER_GRADES_KEY)
    grades = json.loads(blob) if blob else None
    fired = await db.query(_RULE_FIRING_SQL) or []
    now = datetime.now(timezone.utc)
    try:
        trials = await read_trials(db, (grades or {}).get("trial_readings"), now)
    except Exception as exc:
        swallowed("api_gateway.rule_scorecard.trials", exc, logger)
        trials = None
    return {"generated_at": now.isoformat(), "graded_on": (grades or {}).get("generated_at"), "rules": scorecard(rules, fired, grades), "trials": trials}


@router.get("/yardstick", dependencies=[Depends(require_role(Role.VIEWER))])
async def get_yardstick(db=Depends(get_db_optional), redis=Depends(get_redis_optional)):
    """The practice account since it went to 100/40 beside benchmarks carrying
    about the same market risk (shared/utils/yardstick.py). Read only."""
    from datetime import timedelta

    from services.agents.auto_trader import PORTFOLIO, side_fractions
    from shared.utils import yardstick as ys
    from shared.utils.response_cache import cached_json

    if db is None:
        raise HTTPException(status_code=503, detail="The database is unavailable.")

    async def compute() -> Dict[str, Any]:
        rows = [(r["day"], r["equity"], r["spy_close"], r["spy_at_equity"]) for r in await db.query(ys.EQUITY_SQL, PORTFOLIO, ys.SINCE) or []]
        long_size, short_size = side_fractions()
        betas = None
        try:
            fills = [(r["day"], r["symbol"], r["side"], r["filled_qty"]) for r in await db.query(ys.FILLS_SQL, PORTFOLIO) or []]
            names = sorted({s for row in rows for s in ys.positions_after(fills, row[0])} | {"SPY"})
            closes: Dict[str, Dict[Any, float]] = {}
            for r in await db.query(ys.CLOSES_SQL, names, ys.SINCE - timedelta(days=ys.BETA_WINDOW_DAYS + 10)) or []:
                closes.setdefault(r["ticker"], {})[r["day"]] = float(r["close"])
            # The closes are adjusted for later splits, so the recorded shares must be too. A split feed that cannot be read leaves no beta:
            # shares and closes on different scales would give a wrong one.
            traded = sorted({str(f[1]).upper() for f in fills})
            splits = await get_broker("alpaca", redis_client=redis).stock_splits(traded, min(ys._day(f[0]) for f in fills), date.today()) if fills else {}
            betas = ys.interval_betas(rows, fills, closes, ys.SINCE, splits=splits)
        except Exception as exc:
            # The other two benchmarks still stand; the third then reports every interval as missing.
            swallowed("api_gateway.portfolio.yardstick.beta", exc, logger)
        return ys.compare(rows, ys.SINCE, long_size - short_size, betas=betas)

    return await cached_json(getattr(redis, "raw", redis), "api:portfolio:yardstick", compute, ttl=300, max_stale=3600)


@router.get("/exposure")
async def get_book_exposure(redis=Depends(get_redis_optional)):
    """The traded book's net exposure to the market, rates, oil, metals and the
    dollar, as its move for a standard shock, against a limit
    (services/agents/exposure_lens_job.py)."""
    from services.agents.exposure_lens_job import REPORT_KEY

    raw = getattr(redis, "raw", redis) if redis is not None else None
    blob = await raw.get(REPORT_KEY) if raw is not None else None
    return json.loads(blob) if blob else {"generated_at": None, "rows": []}
