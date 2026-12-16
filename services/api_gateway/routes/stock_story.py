"""Read-only views over the subject board's daily counts and a few stored per-stock series.

GET /api/v1/stocks/{ticker}/story   one stock's activity by kind and day against its usual, with closes and earnings
GET /api/v1/stocks/{ticker}/day     what was recorded about one stock on one day
GET /api/v1/stocks/pulse            every kind of data by day against its usual, all subjects and by sector
GET /api/v1/stocks/beats            recent earnings beats and misses for a list of stocks

Counts come from `subject_readings`, written once a day by services/agents/subject_board.py; nothing here counts over the event archive.
Every query is bounded by ticker or day window and a LIMIT. A part that fails to read is named in `unavailable`, never filled with zeros.
"""

import logging
import math
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.sectors import sector_of
from shared.utils.stock_peers import clean_ticker

logger = logging.getLogger("api.stock_story")

router = APIRouter(prefix="/api/v1/stocks", tags=["Stock story"])

MAX_DAYS = 90
MAX_BEAT_TICKERS = 60

_LANES_SQL = """
    SELECT day, kind, events, expected, surprise FROM subject_readings
    WHERE subject = $1 AND day >= CURRENT_DATE - $2::int ORDER BY day, kind LIMIT 3000
"""
_CLOSES_SQL = """
    SELECT day, close FROM daily_bars WHERE ticker = $1 AND day >= CURRENT_DATE - $2::int AND close > 0 ORDER BY day LIMIT 200
"""
_EARNINGS_SQL = """
    SELECT DISTINCT ON (report_date) report_date, eps_actual, eps_estimate FROM earnings_estimates
    WHERE ticker = $1 AND report_date >= CURRENT_DATE - $2::int AND report_date <= CURRENT_DATE + 60
    ORDER BY report_date, snap_day DESC LIMIT 12
"""
_DAY_SQL = """
    SELECT type, occurred_at, headline, url FROM events
    WHERE primary_entity_id = $1 AND occurred_at >= $2::date AND occurred_at < $2::date + 1
    ORDER BY anomaly_score DESC NULLS LAST, occurred_at DESC LIMIT 30
"""
_PULSE_SQL = """
    SELECT day, kind, events, expected, surprise FROM subject_readings
    WHERE subject = '*' AND day >= CURRENT_DATE - $1::int ORDER BY day, kind LIMIT 3000
"""
_SECTOR_SQL = """
    SELECT r.day, p.sic, sum(r.events)::float AS events, sum(r.expected)::float AS expected
    FROM subject_readings r JOIN company_profile p ON p.ticker = substr(r.subject, 7)
    WHERE r.subject LIKE 'stock:%' AND r.day >= CURRENT_DATE - $1::int GROUP BY r.day, p.sic LIMIT 20000
"""
_BEATS_SQL = """
    SELECT ticker, period, surprise_pct FROM earnings_surprises
    WHERE ticker = ANY($1::text[]) AND period >= CURRENT_DATE - 400 ORDER BY ticker, period DESC LIMIT 600
"""


class Cell(BaseModel):
    day: date
    events: Optional[float] = None
    expected: Optional[float] = None
    surprise: Optional[float] = None


class Lane(BaseModel):
    kind: str
    cells: List[Cell]


class Close(BaseModel):
    day: date
    close: float


class Earnings(BaseModel):
    day: date
    eps_actual: Optional[float] = None
    eps_estimate: Optional[float] = None


class Story(BaseModel):
    ticker: str
    days: int
    closes: List[Close]
    lanes: List[Lane]
    earnings: List[Earnings]
    unavailable: List[str]


class DayRecord(BaseModel):
    kind: str
    at: str
    headline: Optional[str] = None
    url: Optional[str] = None


class DayRecords(BaseModel):
    ticker: str
    day: date
    records: List[DayRecord]


class Pulse(BaseModel):
    days: int
    kinds: List[Lane]
    sectors: List[Lane]
    unavailable: List[str]


class Beat(BaseModel):
    period: date
    surprise_pct: Optional[float] = None


class Beats(BaseModel):
    beats: Dict[str, List[Beat]]


def number(value: Any) -> Optional[float]:
    """A stored figure, or None: a missing or non-finite one is never turned into 0."""
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def lanes(rows: List[Dict[str, Any]], key: str = "kind") -> List[Lane]:
    """Rows of (day, key, events, expected, surprise) as one lane per key, days in order, lanes in first-seen order."""
    out: Dict[str, List[Cell]] = {}
    for r in rows:
        name = str(r.get(key) or "")
        if not name or r.get("day") is None:
            continue
        out.setdefault(name, []).append(Cell(day=r["day"], events=number(r.get("events")), expected=number(r.get("expected")),
                                            surprise=number(r.get("surprise"))))
    return [Lane(kind=k, cells=sorted(v, key=lambda c: c.day)) for k, v in out.items()]


def sector_lanes(rows: List[Dict[str, Any]]) -> List[Lane]:
    """Per-SIC sums folded into plain sectors, events and expected added; "Other" is left out as it says nothing."""
    acc: Dict[tuple, List[Optional[float]]] = {}
    for r in rows:
        sector = sector_of(r.get("sic"))
        if sector == "Other" or r.get("day") is None:
            continue
        cell = acc.setdefault((sector, r["day"]), [0.0, 0.0])
        for i, field in enumerate(("events", "expected")):
            v = number(r.get(field))
            if v is not None and cell[i] is not None:
                cell[i] += v
    rows_out = [{"sector": s, "day": d, "events": v[0], "expected": v[1]} for (s, d), v in acc.items()]
    return lanes(sorted(rows_out, key=lambda r: r["sector"]), key="sector")


async def _read(db: Any, name: str, sql: str, *args: Any, unavailable: List[str]) -> List[Dict[str, Any]]:
    try:
        return [dict(r) for r in await db.query(sql, *args) or []]
    except Exception as exc:
        swallowed(f"api_gateway.stock_story.{name}", exc, logger)
        unavailable.append(name)
        return []


def _ticker(raw: str) -> str:
    t = clean_ticker(raw)
    if not t:
        raise HTTPException(status_code=422, detail="Not a ticker.")
    return t


@router.get("/pulse", response_model=Pulse)
async def market_pulse(
    days: int = Query(30, ge=7, le=MAX_DAYS),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
) -> Any:
    """Each kind of data by day against its usual level, across all subjects and by sector of the stocks named."""
    if db is None:
        raise HTTPException(status_code=503, detail="The market pulse is temporarily unavailable.")

    async def compute() -> Dict[str, Any]:
        unavailable: List[str] = []
        kinds = lanes(await _read(db, "kinds", _PULSE_SQL, days, unavailable=unavailable))
        sectors = sector_lanes(await _read(db, "sectors", _SECTOR_SQL, days, unavailable=unavailable))
        return Pulse(days=days, kinds=kinds, sectors=sectors, unavailable=unavailable).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", None), cache_key("stock_pulse", days=days), compute, ttl=600, max_stale=6 * 3600)


@router.get("/beats", response_model=Beats)
async def earnings_beats(
    tickers: str = Query(..., description=f"Comma-separated tickers, at most {MAX_BEAT_TICKERS}"),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
    db=Depends(get_db_optional),
) -> Beats:
    """Each stock's results against estimates for about the last four quarters, newest first. A stock with none stored is absent."""
    if db is None:
        raise HTTPException(status_code=503, detail="Earnings results are temporarily unavailable.")
    wanted = sorted({t for t in (clean_ticker(x) for x in tickers.split(",")) if t})[:MAX_BEAT_TICKERS]
    out: Dict[str, List[Beat]] = {}
    if wanted:
        for r in await _read(db, "beats", _BEATS_SQL, wanted, unavailable=[]):
            rows = out.setdefault(r["ticker"], [])
            if len(rows) < 4:
                rows.append(Beat(period=r["period"], surprise_pct=number(r.get("surprise_pct"))))
    return Beats(beats=out)


@router.get("/{ticker}/story", response_model=Story)
async def stock_story(
    ticker: str,
    days: int = Query(90, ge=14, le=MAX_DAYS),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
) -> Any:
    """One stock's daily activity by kind against its usual level, beside its closes and earnings dates."""
    t = _ticker(ticker)
    if db is None:
        raise HTTPException(status_code=503, detail="The stock story is temporarily unavailable.")

    async def compute() -> Dict[str, Any]:
        unavailable: List[str] = []
        lane_rows = await _read(db, "lanes", _LANES_SQL, f"stock:{t}", days, unavailable=unavailable)
        closes = [Close(day=r["day"], close=float(r["close"])) for r in await _read(db, "closes", _CLOSES_SQL, t, days, unavailable=unavailable)
                  if number(r.get("close")) is not None]
        earnings = [Earnings(day=r["report_date"], eps_actual=number(r.get("eps_actual")), eps_estimate=number(r.get("eps_estimate")))
                    for r in await _read(db, "earnings", _EARNINGS_SQL, t, days, unavailable=unavailable)]
        return Story(ticker=t, days=days, closes=closes, lanes=lanes(lane_rows), earnings=earnings,
                     unavailable=unavailable).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", None), cache_key("stock_story", ticker=t, days=days), compute, ttl=600, max_stale=6 * 3600)


@router.get("/{ticker}/day", response_model=DayRecords)
async def stock_day(
    ticker: str,
    day: date = Query(..., description="The day, YYYY-MM-DD, within the last 90 days"),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
    db=Depends(get_db_optional),
) -> DayRecords:
    """What was recorded with this stock as its main subject on one day, most unusual first, at most 30."""
    t = _ticker(ticker)
    if not (date.today() - timedelta(days=MAX_DAYS) <= day <= date.today()):
        raise HTTPException(status_code=422, detail="Pick a day within the last 90 days.")
    if db is None:
        raise HTTPException(status_code=503, detail="Stock records are temporarily unavailable.")
    try:
        rows = [dict(r) for r in await db.query(_DAY_SQL, t, day) or []]
    except Exception as exc:
        swallowed("api_gateway.stock_story.day", exc, logger, detail=t)
        raise HTTPException(status_code=503, detail="Stock records are temporarily unavailable.")
    records = [DayRecord(kind=str(r.get("type") or ""), at=str(r.get("occurred_at") or ""), headline=r.get("headline"), url=r.get("url"))
               for r in rows]
    return DayRecords(ticker=t, day=day, records=records)
