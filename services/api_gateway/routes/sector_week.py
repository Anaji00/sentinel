"""GET /api/v1/market/sector-week: each sector's move on each of the last five sessions."""

import asyncio
import logging
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils.market_cap import CAPS_KEY
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.sector_week import sector_week
from shared.utils.sectors import sector_of

logger = logging.getLogger("api.sector_week")

router = APIRouter(prefix="/api/v1/market", tags=["Market"])

MIN_CAP_USD = 1e9
_CLOSES_SQL = """
    SELECT ticker, day, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 16 AND close > 0 ORDER BY ticker, day
"""
_PROFILE_SQL = "SELECT ticker, sic FROM company_profile WHERE ticker = ANY($1::text[])"


class SectorWeek(BaseModel):
    days: List[str]
    sectors: Dict[str, List[Optional[float]]]


async def _compute(db: Any, raw: Any) -> Dict[str, Any]:
    table = await raw.hgetall(CAPS_KEY) or {}
    caps = {(k.decode() if isinstance(k, bytes) else str(k)): float(v.decode() if isinstance(v, bytes) else v) for k, v in table.items()}
    names = sorted(t for t, c in caps.items() if c >= MIN_CAP_USD)
    if not names:
        raise HTTPException(status_code=503, detail="The market-cap table is not loaded.")
    daily: Dict[str, list] = {}
    for r in await db.query(_CLOSES_SQL, names) or []:
        daily.setdefault(str(r["ticker"]).upper(), []).append((r["day"], r["close"]))
    sectors = {str(r["ticker"]).upper(): sector_of(r["sic"]) for r in await db.query(_PROFILE_SQL, names) or []}
    return await asyncio.to_thread(sector_week, daily, caps, sectors)


@router.get("/sector-week", response_model=SectorWeek)
async def read_sector_week(
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
):
    if db is None or redis is None:
        raise HTTPException(status_code=503, detail="Not available right now.")
    raw = getattr(redis, "raw", redis)
    try:
        return await cached_json(raw, cache_key("sector_week"), lambda: _compute(db, raw), ttl=900, max_stale=3600)
    except HTTPException:
        raise
    except Exception as exc:
        swallowed("api_gateway.sector_week", exc, logger)
        raise HTTPException(status_code=503, detail="The week by sector is temporarily unavailable.")
