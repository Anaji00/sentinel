"""
services/api_gateway/routes/stock_numbers.py

The trader numbers view for a stock page (16 Dec 2026): the latest card the nightly job wrote (services/agents/numbers_job.py), its
scorecard against all stocks and within its sector, and its sector's medians. Description, not a call: nothing here is a forecast,
nothing trades on it, and a figure that cannot be known is null.
"""
import json
import logging
from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils.local_companies import HQ_KEY
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.stock_peers import clean_ticker

logger = logging.getLogger("api.stock_numbers")
router = APIRouter(prefix="/api/v1/stocks", tags=["Stock numbers"])

_CARD_SQL = """
    SELECT day, sector, card, score, sector_score, updated_at FROM stock_numbers_daily
    WHERE ticker = $1 AND day > CURRENT_DATE - 10 ORDER BY day DESC LIMIT 1
"""
_SECTOR_SQL = "SELECT members, medians FROM stock_numbers_sectors WHERE day = $1 AND sector = $2"
NOTE = ("Figures from SEC filings (trailing twelve months, as filed) and daily closes; scores are percentiles, 100 the best, against every "
        "stock covered and within its sector. A description of the company and its price, not a forecast or a recommendation.")


@router.get("/{ticker}/numbers")
async def numbers(
    ticker: str,
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """{ticker, available, as_of, period_end, debt_as_of, sector, note, business:{revenue, net_income, ebitda, fcf, debt, net_debt, eps, gross_margin,
    operating_margin, net_margin, fcf_margin, sbc_to_revenue, roe, roic, net_debt_to_ebitda, interest_coverage, current_ratio,
    accruals_to_assets, payout}, valuation:{market_cap, ev, pe, ev_ebitda, ev_sales, p_fcf, fcf_yield, earnings_yield, shareholder_yield},
    growth:{revenue_growth, eps_growth, fcf_growth}, against_own_past:{pe|ev_ebitda|ev_sales|p_fcf: {percentile, median, points}},
    f_score:{score, of, tests}|null, price:{close, day, vs_sma20, vs_sma50, vs_sma200, trend, last_cross:{day, kind}, ret_1m, ret_3m,
    ret_6m, ret_12_1, from_52w_high, from_52w_low, rsi14, atr_pct, vol_3m, beta_1y, rel_spy_3m, volume_vs_50d}, estimates:{report_date,
    eps_estimate, change_30d, change_90d}|null, score:{value, growth, quality, balance_sheet, momentum}, sector_score:{same},
    sector_medians:{members, pe, ev_ebitda, ev_sales, p_fcf, fcf_yield, gross_margin, operating_margin, roic, revenue_growth}|null}.
    Margins, returns, yields and growth are percentages; money is USD. available is false (and the rest absent) when the stock is not
    covered: under $1B, no SEC figures, or no recent close."""
    t = clean_ticker(ticker)
    if not t:
        raise HTTPException(status_code=422, detail="Not a ticker.")
    if db is None:
        raise HTTPException(status_code=503, detail="Stock data is temporarily unavailable.")
    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        try:
            row = await db.query_one(_CARD_SQL, t)
        except Exception as exc:
            swallowed("api_gateway.stock_numbers.card", exc, logger, detail=t)
            raise HTTPException(status_code=503, detail="Stock numbers are temporarily unavailable.")
        if not row:
            return {"ticker": t, "available": False, "note": NOTE}
        card = dict(row["card"] or {})
        medians = None
        if row["sector"]:
            try:
                sec = await db.query_one(_SECTOR_SQL, row["day"], row["sector"])
                if sec:
                    medians = {"members": sec["members"], **(sec["medians"] or {})}
            except Exception as exc:
                swallowed("api_gateway.stock_numbers.sector", exc, logger, detail=t)
        # The company's home city from EDGAR (shared/utils/local_companies.py, 17 Dec 2026): US addresses only, absent until read.
        hq = None
        try:
            blob = await raw.hget(HQ_KEY, t) if raw is not None else None
            hq = json.loads(blob) if blob else None
        except Exception as exc:
            swallowed("api_gateway.stock_numbers.hq", exc, logger, detail=t)
        return {"ticker": t, "available": True, "as_of": card.get("as_of"), "period_end": card.get("period_end"), "hq": hq,
                "debt_as_of": card.get("debt_as_of"),
                "sector": row["sector"], "note": NOTE,
                **{k: card.get(k) for k in ("business", "valuation", "growth", "against_own_past", "f_score", "price", "estimates",
                                    # the wider card, 17 Dec 2026 (absent on older cards)
                                    "operations", "balance_sheet", "capital_return", "altman_z", "beneish_m", "bank",
                                    "positioning", "ownership", "insiders", "earnings_record", "options", "attention")},
                "score": row["score"], "sector_score": row["sector_score"], "sector_medians": medians,
                # The database client hands timestamps back as ISO text already (shared/db TimescaleClient._sanitize_row).
                "updated_at": row["updated_at"]}

    return await cached_json(raw, cache_key("stock_numbers_v2", ticker=t), compute, ttl=600, max_stale=3600)
