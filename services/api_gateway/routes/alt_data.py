"""
services/api_gateway/routes/alt_data.py

/alt-data: what the free alternative-data feeds say and whether each is current (services/collector-macro/alt_data.py).
Shown for context. Nothing here is a trading signal: see reports/Alternative data results - 3 Dec.md for what the tests found.
"""
from __future__ import annotations

import math
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from services.api_gateway.dependencies import get_db, get_redis_client
from shared.utils import altdata_context as ac
from shared.utils import altdata_imf as imf
from shared.utils import altdata_keyed as keyed
from shared.utils import altdata_portwatch as pw
from shared.utils import altdata_publishers as pub
from shared.utils import altdata_view as view
from shared.utils.altdata_health import FEEDS, FeedHealth, assess
from shared.utils.altdata_map import TOTAL
from shared.utils.altdata_series import NPM_PACKAGES
from shared.utils.macro_publishers import PUBLISHED
from shared.utils.rbac import Role, require_role
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.stock_peers import clean_ticker

router = APIRouter(prefix="/api/v1", tags=["Alternative Data"])

SPARK_WEEKS = 26


class Traffic(BaseModel):
    id: str
    name: str
    as_of: date
    per_day: float                         # mean of the 28 days ending as_of
    yoy_pct: Optional[float]               # against the same 28 days a year earlier
    weekly: List[float]                    # 28-day means, one per week, oldest first


class RetailLine(BaseModel):
    naics: str
    label: str
    month: date
    estimate: str
    yoy_pct: float
    versus_total_pts: float


class Retail(BaseModel):
    published_at: date
    total_yoy_pct: float
    lines: List[RetailLine]


class Pressure(BaseModel):
    vintage: date
    months: List[date]
    values: List[float]


class Attention(BaseModel):
    ticker: str
    article: str
    times_usual: float                     # mean daily views over the latest week, against the typical day of the eight weeks before


class AttentionBoard(BaseModel):
    day: date
    companies: int
    top: List[Attention]


class AltData(BaseModel):
    health: List[FeedHealth]
    chokepoints: List[Traffic]
    ports: List[Traffic]
    retail: Optional[Retail]
    pressure: Optional[Pressure]
    attention: Optional[AttentionBoard]
    series: List[view.SeriesLine]
    world: List[view.SeriesLine]
    rates: List[view.SeriesLine]
    downloads: List[view.SeriesLine]
    publisher_check: List[pub.Comparison]
    notes: Dict[str, str]


NOTES = {
    "portwatch": "Source: International Monetary Fund, PortWatch (portwatch.imf.org). Estimates from ship position signals, released "
                 "weekly; the IMF revises past figures. Year-on-year changes are computed here.",
    "census_retail": "Source: US Census Bureau advance monthly retail sales. A survey estimate by kind of business, about two weeks "
                     "after the month. It is not credit or debit card data.",
    "gscpi": "© Federal Reserve Bank of New York. Content from the New York Fed subject to the Terms of Use at newyorkfed.org. "
             "Zero is average pressure; positive is tighter than average.",
    "wikipedia": "Wikimedia page views by people (CC0) of the English article on each of the 800 most traded companies that have one. "
                 "Attention, not sales or sentiment: news of any kind raises it.",
    "series": "Indeed Hiring Lab (CC BY 4.0), the Bureau of Transportation Statistics, and drought data courtesy of NDMC, via "
              "https://droughtmonitor.unl.edu.",
    "world": "Source: International Monetary Fund, Primary Commodity Price System, data.imf.org. Monthly averages; changes against "
             "a year earlier are computed here.",
    "rates": "Source: Bank for International Settlements, central bank policy rates and consumer prices, data.bis.org. Monthly "
             "values; changes against a year earlier are computed here.",
    "downloads": "Daily downloads of one package each company publishes, from the npm registry. Build machines and mirrors download too.",
    "publishers": "Release events now come from the publishers. This compares their figures with the first releases FRED had stored before 4 Dec "
                  "2026; a gap can be a later revision. BLS.gov cannot vouch for the data or analyses derived from these data after the data have "
                  "been retrieved from BLS.gov.",
    "use": "Context only. None of these feeds the stock model, an alert or the trader.",
    "satellite": "No free source counts cars in retail parking lots. The satellite data Sentinel does have is radar over shipping "
                 "chokepoints, shown on the OSINT page.",
}


def _mean(daily: Mapping[date, float], end: date) -> Optional[float]:
    values = [daily[d] for d in (end - timedelta(days=i) for i in range(pw.WINDOW_DAYS)) if d in daily]
    return sum(values) / len(values) if len(values) >= pw.MIN_WINDOW_DAYS else None


def traffic(rows: Sequence[Mapping[str, Any]], field: str) -> List[Traffic]:
    """Per entity: the latest 28-day mean of `field`, its year-on-year change and half a year of weekly points. Busiest first."""
    series: Dict[str, Dict[date, float]] = {}
    names: Dict[str, str] = {}
    for r in rows:
        if r[field] is not None:
            series.setdefault(r["entity_id"], {})[r["obs_date"]] = float(r[field])
            names[r["entity_id"]] = r["name"]
    out = []
    for entity, daily in series.items():
        end = max(daily)
        level = _mean(daily, end)
        if level is None:
            continue
        year_ago = _mean(daily, end - timedelta(days=pw.YEAR_DAYS))
        weekly = [m for m in (_mean(daily, end - timedelta(weeks=w)) for w in range(SPARK_WEEKS - 1, -1, -1)) if m is not None]
        out.append(Traffic(id=entity, name=names[entity], as_of=end, per_day=level,
                           yoy_pct=(level / year_ago - 1) * 100 if year_ago else None, weekly=weekly))
    return sorted(out, key=lambda t: -t.per_day)


async def _traffic(db: Any, kind: str, field: str) -> List[Traffic]:
    rows = await db.query(
        f"SELECT DISTINCT ON (entity_id, obs_date) entity_id, name, obs_date, {field} FROM portwatch_daily "
        "WHERE kind = $1 AND obs_date > (SELECT max(obs_date) FROM portwatch_daily WHERE kind = $1) - $2::int "
        "ORDER BY entity_id, obs_date, first_seen_at DESC", kind, pw.YEAR_DAYS + SPARK_WEEKS * 7 + pw.WINDOW_DAYS)
    return traffic(rows or [], field)


_NEWEST = {
    "portwatch": "SELECT max(obs_date) AS d FROM portwatch_daily",
    "census_retail": "SELECT max(release_period) AS d FROM census_retail_releases",
    "gscpi": "SELECT max(month) AS d FROM gscpi_vintages",
    "wikipedia": "SELECT max(day) AS d FROM wiki_pageviews_daily",
    "census_ports": "SELECT max(month) AS d FROM census_port_imports",
    "nasa_fires": "SELECT max(day) AS d FROM firms_area_daily",
    **{feed: f"SELECT max(obs_date) AS d FROM alt_series WHERE feed = '{feed}'" for feed in ("npm", "indeed", "bts", "drought", "imf", "bis")},
    "bls": "SELECT max(period) AS d FROM macro_publisher_values WHERE publisher = 'bls'",
    "nyfed_target": "SELECT max(period) AS d FROM macro_publisher_values WHERE publisher = 'nyfed'",
}


def off_reason(feed: str) -> str:
    """Why a feed is not meant to be running, or "" when it is."""
    if feed == "portwatch" and (os.getenv("PORTWATCH_ENABLED") or "1").strip().lower() in {"0", "false", "no", "off"}:
        return "Turned off by PORTWATCH_ENABLED."
    if feed == "imf" and not imf.enabled():
        return f"Not read on a schedule: set {imf.ENABLE_ENV}=1 once the IMF terms are settled."
    env = keyed.KEY_ENV.get(feed)
    return f"Idle until the free key {env} is set in .env." if env and not keyed.configured(env) else ""


async def _health(db: Any) -> List[FeedHealth]:
    log = {r["feed"]: r for r in await db.query(
        "SELECT feed, max(attempted_at) FILTER (WHERE ok) AS last_ok, "
        "(array_agg(detail ORDER BY attempted_at DESC) FILTER (WHERE NOT ok))[1] AS last_error "
        "FROM altdata_fetch_log GROUP BY feed") or []}
    now = datetime.now(timezone.utc)
    out = []
    for feed in FEEDS:
        row = log.get(feed) or {}
        last_ok = row.get("last_ok")
        found = await db.query(_NEWEST[feed])
        reason = off_reason(feed)
        out.append(assess(feed, now, datetime.fromisoformat(last_ok) if isinstance(last_ok, str) else last_ok,
                          found[0]["d"] if found else None, row.get("last_error"), not reason, reason))
    return out


async def _attention(db: Any) -> Optional[AttentionBoard]:
    rows = await db.query(
        "SELECT f.ticker, a.article, f.value, f.day, count(*) OVER () AS n FROM stock_features_daily f JOIN wiki_articles a USING (ticker) "
        "WHERE f.feature = 'alt_wiki_attention' AND f.day = (SELECT max(day) FROM stock_features_daily WHERE feature = 'alt_wiki_attention') "
        "ORDER BY f.value DESC LIMIT 15") or []
    if not rows:
        return None
    top = []
    for r in rows:
        v = r.get("value")
        if v is None or not math.isfinite(float(v)):
            continue
        top.append(Attention(ticker=r["ticker"], article=str(r.get("article") or "").replace("_", " "),
                             times_usual=math.exp(max(-50.0, min(50.0, float(v))))))
    return AttentionBoard(day=rows[0]["day"], companies=rows[0]["n"], top=top)


async def _retail(db: Any) -> Optional[Retail]:
    rows = await db.query(
        "SELECT naics, label, period, estimate, sales, sales_year_ago, published_at FROM census_retail_releases "
        "WHERE release_period = (SELECT max(release_period) FROM census_retail_releases)") or []
    yoy = {}
    for r in rows:
        s, sy = r.get("sales"), r.get("sales_year_ago")
        if s is not None and sy is not None and float(sy) != 0.0 and math.isfinite(float(s)) and math.isfinite(float(sy)):
            yoy[r["naics"]] = (float(s) / float(sy) - 1.0) * 100.0
    if TOTAL not in yoy:
        return None
    lines = [RetailLine(naics=r["naics"], label=r["label"], month=r["period"], estimate=r["estimate"], yoy_pct=yoy[r["naics"]],
                        versus_total_pts=yoy[r["naics"]] - yoy[TOTAL])
             for r in rows if r["naics"] != TOTAL and len(r["naics"]) == 3 and r["naics"] in yoy]
    return Retail(published_at=rows[0]["published_at"], total_yoy_pct=yoy[TOTAL],
                  lines=sorted(lines, key=lambda x: -x.versus_total_pts))


async def _pressure(db: Any) -> Optional[Pressure]:
    rows = await db.query(
        "SELECT vintage, month, value FROM gscpi_vintages WHERE vintage = (SELECT max(vintage) FROM gscpi_vintages) "
        "ORDER BY month DESC LIMIT 60") or []
    if not rows:
        return None
    rows = list(reversed(rows))
    return Pressure(vintage=rows[0]["vintage"], months=[r["month"] for r in rows], values=[r["value"] for r in rows])


_SERIES = """
    SELECT DISTINCT ON (series, obs_date) series, obs_date, value FROM alt_series WHERE feed = $1 AND obs_date >= $2
    ORDER BY series, obs_date, first_seen_at DESC
"""


async def _series_rows(db: Any, feed: str, days: int) -> List[Mapping[str, Any]]:
    return await db.query(_SERIES, feed, date.today() - timedelta(days=days)) or []


async def _series(db: Any) -> List[view.SeriesLine]:
    return view.board({"indeed": await _series_rows(db, "indeed", 600), "bts": await _series_rows(db, "bts", 1500),
                       "drought": await _series_rows(db, "drought", 1100)})


async def _publisher_check(db: Any) -> List[pub.Comparison]:
    original = [pub.Value(series=r["series"], publisher=r["publisher"], period=r["period"], value=r["value"]) for r in await db.query(
        "SELECT DISTINCT ON (series, period) series, publisher, period, value FROM macro_publisher_values "
        "WHERE period >= CURRENT_DATE - 760 ORDER BY series, period, first_seen_at DESC") or []]
    fred = {(r["series_id"], r["period"]): float(r["value"]) for r in await db.query(
        "SELECT series_id, period, value FROM macro_first_release WHERE period >= CURRENT_DATE - 760") or []}
    return pub.compare(original, fred)


class StockFact(BaseModel):
    feature: str
    text: str
    as_of: date


class StockReading(BaseModel):
    headline: str
    occurred_at: str


class StockAltData(BaseModel):
    ticker: str
    facts: List[StockFact]
    attention: Optional[view.SeriesLine]
    downloads: Optional[view.SeriesLine]
    readings: List[StockReading]
    note: str


STOCK_NOTE = "Background only. Each of these was tested against returns and did not predict them, or has not been tested."


@router.get("/alt-data/stock/{ticker}", response_model=StockAltData, dependencies=[Depends(require_role(Role.VIEWER))])
async def alt_data_stock(ticker: str, db: Any = Depends(get_db), redis: Any = Depends(get_redis_client)) -> Any:
    symbol = clean_ticker(ticker)
    if not symbol:
        raise HTTPException(status_code=400, detail="not a stock symbol")

    async def compute() -> Dict[str, Any]:
        facts = [StockFact(feature=r["feature"], text=ac.describe(r["feature"], float(r["value"])), as_of=r["day"]) for r in await db.query(
            "SELECT DISTINCT ON (feature) feature, value, day FROM stock_features_daily WHERE ticker = $1 AND feature = ANY($2::text[]) "
            "AND day > CURRENT_DATE - 75 ORDER BY feature, day DESC", symbol, sorted(ac.FEATURE_TEXT)) or []]
        views = {r["day"]: float(r["views"]) for r in await db.query(
            "SELECT day, views FROM wiki_pageviews_daily WHERE ticker = $1 AND day >= CURRENT_DATE - 600", symbol) or []}
        npm = {r["obs_date"]: float(r["value"]) for r in await db.query(
            "SELECT DISTINCT ON (obs_date) obs_date, value FROM alt_series WHERE feed = 'npm' AND series = $1 AND obs_date >= CURRENT_DATE - 600 "
            "ORDER BY obs_date, first_seen_at DESC", symbol) or []}
        readings = [StockReading(headline=r["headline"], occurred_at=str(r["occurred_at"])) for r in await db.query(
            "SELECT headline, occurred_at FROM events WHERE type = 'alt_data_reading' AND primary_entity_id = $1 "
            "AND occurred_at > NOW() - INTERVAL '90 days' ORDER BY occurred_at DESC LIMIT 5", symbol) or []]
        return StockAltData(ticker=symbol, facts=facts, attention=view.windowed(views, symbol, "Wikipedia page views", "a day"),
                            downloads=view.windowed(npm, symbol, f"npm downloads of {NPM_PACKAGES.get(symbol, '')}", "a day"),
                            readings=readings, note=STOCK_NOTE).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", redis), cache_key("alt_data_stock", ticker=symbol), compute, ttl=900, max_stale=3600)


class PortValue(BaseModel):
    month: date
    port: str
    port_name: str
    value_usd: Optional[int]               # general imports, all product chapters added up
    vessel_kg: Optional[int]
    first_seen_at: datetime


class FireDay(BaseModel):
    area: str
    day: date
    detections: int
    frp_total: float
    first_seen_at: datetime


class KeyedFeeds(BaseModel):
    port_month: Optional[date]             # newest month stored; the backfill loads the oldest months first
    ports: List[PortValue]                 # that month, largest import value first
    fires: List[FireDay]                   # newest day first
    notes: Dict[str, str]


KEYED_NOTES = {
    "census_ports": "Source: US Census Bureau imports by port. Monthly, published about two months after the month. This product uses the "
                    "Census Bureau Data API but is not endorsed or certified by the Census Bureau.",
    "nasa_fires": "Source: NASA FIRMS satellite heat detections inside fixed areas. A detection is a hot spot, not a confirmed fire or "
                  "attack, and cloud hides some.",
    "use": NOTES["use"],
}


@router.get("/alt-data/keyed", response_model=KeyedFeeds, dependencies=[Depends(require_role(Role.VIEWER))])
async def alt_data_keyed(db: Any = Depends(get_db), redis: Any = Depends(get_redis_client)) -> Any:
    async def compute() -> Dict[str, Any]:
        ports = [PortValue(**dict(r)) for r in await db.query(
            "SELECT month, port, max(port_name) AS port_name, sum(value_usd)::bigint AS value_usd, sum(vessel_kg)::bigint AS vessel_kg, "
            "max(first_seen_at) AS first_seen_at FROM census_port_imports WHERE month = (SELECT max(month) FROM census_port_imports) "
            "GROUP BY month, port ORDER BY sum(value_usd) DESC NULLS LAST LIMIT 25") or []]
        fires = [FireDay(**dict(r)) for r in await db.query(
            "SELECT area, day, detections, frp_total, first_seen_at FROM firms_area_daily WHERE day > CURRENT_DATE - 60 "
            "ORDER BY day DESC, area") or []]
        return KeyedFeeds(port_month=ports[0].month if ports else None, ports=ports, fires=fires, notes=KEYED_NOTES).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", redis), cache_key("alt_data_keyed"), compute, ttl=600, max_stale=3600)


class MacroRelease(BaseModel):
    indicator: str
    source: str
    occurred_at: datetime


class MacroSources(BaseModel):
    from_publishers: List[str]             # series ids now read from the original publisher rather than FRED
    latest: List[MacroRelease]             # newest stored release of each indicator
    note: str


@router.get("/alt-data/macro-sources", response_model=MacroSources, dependencies=[Depends(require_role(Role.VIEWER))])
async def alt_data_macro_sources(db: Any = Depends(get_db), redis: Any = Depends(get_redis_client)) -> Any:
    async def compute() -> Dict[str, Any]:
        rows = await db.query(
            "SELECT DISTINCT ON (primary_entity_id) primary_entity_id, source, occurred_at FROM events WHERE type = 'macro_release' "
            "AND occurred_at > NOW() - INTERVAL '120 days' ORDER BY primary_entity_id, occurred_at DESC") or []
        latest = [MacroRelease(indicator=str(r["primary_entity_id"]).removeprefix("MACRO:"), source=r["source"], occurred_at=r["occurred_at"])
                  for r in rows]
        return MacroSources(from_publishers=sorted(PUBLISHED), latest=sorted(latest, key=lambda x: x.occurred_at, reverse=True),
                            note="Releases dated before the switch on 4 Dec 2026 show FRED. A series with no new release since then still does."
                            ).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", redis), cache_key("alt_data_macro_sources"), compute, ttl=600, max_stale=3600)


@router.get("/alt-data", response_model=AltData, dependencies=[Depends(require_role(Role.VIEWER))])
async def alt_data(db: Any = Depends(get_db), redis: Any = Depends(get_redis_client)) -> Any:
    async def compute() -> Dict[str, Any]:
        return AltData(health=await _health(db), chokepoints=await _traffic(db, "chokepoint", "n_total"),
                       ports=await _traffic(db, "port", "import_container"), retail=await _retail(db),
                       pressure=await _pressure(db), attention=await _attention(db), series=await _series(db),
                       world=view.world(await _series_rows(db, "imf", 1200)),
                       rates=view.rates(await _series_rows(db, "bis", 1200)),
                       downloads=view.downloads(await _series_rows(db, "npm", 600), NPM_PACKAGES),
                       publisher_check=await _publisher_check(db), notes=NOTES).model_dump(mode="json")

    return await cached_json(getattr(redis, "raw", redis), cache_key("alt_data"), compute, ttl=600, max_stale=3600)
