"""
services/collector-macro/alt_data.py

Three free alternative-data feeds, stored point in time (reports/Alternative data feasibility - 2 Dec.md):

  portwatch      IMF PortWatch: 28 chokepoints and 15 US ports, daily, released weekly. Estimates from ship signals; history is revised.
  census_retail  US Census advance retail sales by kind of business. A survey estimate, NOT card-spending data.
  gscpi          NY Fed Global Supply Chain Pressure Index, with its past vintages.

Measurement only: nothing here publishes to Kafka, raises an alert or reaches the model or the trader. The stock features it writes
(alt_retail_rel_yoy, alt_transit_yoy) are read only by trials that name them.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional, Tuple

from shared.utils import altdata_census as census
from shared.utils import altdata_gscpi as gscpi
from shared.utils import altdata_portwatch as pw
from shared.utils.altdata_feed import Sync, run_feed
from shared.utils.altdata_map import SHIPPING_GROUPS, SIC_TO_NAICS, TOTAL, US_PORTS, naics_for
from shared.utils.quiet_failures import swallowed
from shared.utils.xlsx_lite import read_rows

logger = logging.getLogger("collector.macro.alt_data")

CHECK_INTERVAL_SEC = 12 * 3600
REQUEST_PAUSE_SEC = 1.0
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"

PORTWATCH_BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services"
PORTWATCH_SERVICES = {"chokepoint": "Daily_Chokepoints_Data", "port": "Daily_Ports_Data"}
PORTWATCH_FIRST_DAY = date(2019, 1, 1)
PORTWATCH_LOOKBACK_DAYS = 120            # revisions older than this are not re-read
PORTWATCH_PAGE = 1000                    # the service refuses nothing smaller, and a small page keeps this 384 MB container flat
CHOKEPOINTS = 28

CENSUS_CURRENT_URL = "https://www.census.gov/retail/marts/www/marts_current.xlsx"
CENSUS_ARCHIVE_URL = "https://www2.census.gov/retail/releases/historical/marts/"
GSCPI_URL = "https://www.newyorkfed.org/medialibrary/research/interactives/data/gscpi/gscpi_interactive_data.csv"

RETAIL_FEATURE, TRANSIT_FEATURE = "alt_retail_rel_yoy", "alt_transit_yoy"
_CLASS_FIELD = {"tanker": "n_tanker", "dry_bulk": "n_dry_bulk", "container": "n_container"}

_PW_COLUMNS = ("entity_id", "kind", "name", "obs_date", *pw.VALUE_FIELDS, "backfill")
_PW_INSERT = f"INSERT INTO portwatch_daily ({', '.join(_PW_COLUMNS)}) VALUES ({', '.join(f'${i + 1}' for i in range(len(_PW_COLUMNS)))})"
_PW_STORED = f"""
    SELECT DISTINCT ON (entity_id, obs_date) entity_id, obs_date, {', '.join(pw.VALUE_FIELDS)} FROM portwatch_daily
    WHERE kind = $1 AND obs_date BETWEEN $2 AND $3 ORDER BY entity_id, obs_date, first_seen_at DESC
"""
_FEATURE_INSERT = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO NOTHING
"""
_RETAIL_INSERT = """
    INSERT INTO census_retail_releases (release_period, naics, label, period, estimate, sales, sales_year_ago, published_at, source_file)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (release_period, naics) DO NOTHING
"""
_GSCPI_INSERT = "INSERT INTO gscpi_vintages (vintage, month, value) VALUES ($1, $2, $3) ON CONFLICT (vintage, month) DO NOTHING"
_LAST_OK = "SELECT detail FROM altdata_fetch_log WHERE feed = $1 AND ok ORDER BY attempted_at DESC LIMIT 1"


def portwatch_enabled() -> bool:
    return (os.getenv("PORTWATCH_ENABLED") or "1").strip().lower() not in {"0", "false", "no", "off"}


async def _get(session: Any, url: str, params: Optional[Dict[str, Any]] = None) -> Tuple[bytes, Dict[str, str]]:
    async with session.get(url, params=params) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url.split('?')[0]}")
        return await resp.read(), dict(resp.headers)


async def _json(session: Any, url: str, params: Dict[str, Any]) -> Dict[str, Any]:
    async with session.get(url, params=params) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} from {url}")
        return await resp.json(content_type=None)


# -- PortWatch ----------------------------------------------------------------

def _where(kind: str, since: date) -> str:
    cond = f"date >= DATE '{since.isoformat()}'"
    if kind == "port":
        cond += " AND portid IN (" + ", ".join(f"'{p}'" for p in sorted(US_PORTS)) + ")"
    return cond


async def _edit_stamp(session: Any) -> str:
    stamps = []
    for service in PORTWATCH_SERVICES.values():
        meta = await _json(session, f"{PORTWATCH_BASE}/{service}/FeatureServer/0", {"f": "json"})
        edited = (meta.get("editingInfo") or {}).get("dataLastEditDate")
        if edited is None:
            raise RuntimeError(f"PortWatch {service} reports no edit date: {str(meta.get('error'))[:200]}")
        stamps.append(str(edited))
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    return "edited " + "/".join(stamps)


async def _pull(session: Any, db: Any, kind: str, since: date, backfill: bool) -> int:
    url = f"{PORTWATCH_BASE}/{PORTWATCH_SERVICES[kind]}/FeatureServer/0/query"
    offset = added = 0
    while True:
        payload = await _json(session, url, {"where": _where(kind, since), "outFields": "*", "orderByFields": "ObjectId",
                                             "resultOffset": offset, "resultRecordCount": PORTWATCH_PAGE, "f": "json"})
        rows = pw.parse_features(payload, kind)
        if rows:
            days = [r.obs_date for r in rows]
            stored = {(s["entity_id"], s["obs_date"]): tuple(s[f] for f in pw.VALUE_FIELDS)
                      for s in await db.query(_PW_STORED, kind, min(days), max(days)) or []}
            fresh = pw.new_or_revised(rows, stored)
            if fresh:
                await db.execute_many(_PW_INSERT, [(r.entity_id, r.kind, r.name, r.obs_date, *r.values(), backfill) for r in fresh])
                added += len(fresh)
        offset += len(rows)
        if not rows or not payload.get("exceededTransferLimit"):
            if offset == 0:
                raise RuntimeError(f"PortWatch returned no {kind} rows since {since}")
            return added
        await asyncio.sleep(REQUEST_PAUSE_SEC)


async def _transit_features(db: Any, today: date) -> int:
    """Today's year-on-year transits by vessel class for the shipping stocks, from the figures known today."""
    rows = await db.query(
        "SELECT DISTINCT ON (entity_id, obs_date) obs_date, n_tanker, n_dry_bulk, n_container FROM portwatch_daily "
        "WHERE kind = 'chokepoint' AND obs_date >= $1 ORDER BY entity_id, obs_date, first_seen_at DESC",
        today - timedelta(days=pw.YEAR_DAYS + 60)) or []
    out = []
    for group, tickers in SHIPPING_GROUPS.items():
        value = pw.year_on_year(pw.total_by_day(rows, _CLASS_FIELD[group], CHOKEPOINTS), pw.last_sunday(today))
        if value is not None:
            out.extend((t, today, TRANSIT_FEATURE, value, "imf_portwatch") for t in tickers)
    if out:
        await db.execute_many(_FEATURE_INSERT, out)
    return len(out)


async def sync_portwatch(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    stamp = await _edit_stamp(session)
    last = await db.query(_LAST_OK, "portwatch") or []
    added = 0
    if not last or last[0]["detail"] != stamp:
        backfill = not last                  # until one pass has succeeded, a resumed first load is still the history load
        since = PORTWATCH_FIRST_DAY if backfill else today - timedelta(days=PORTWATCH_LOOKBACK_DAYS)
        for kind in PORTWATCH_SERVICES:
            added += await _pull(session, db, kind, since, backfill)
        await _transit_features(db, today)
    newest = await db.query("SELECT max(obs_date) AS d FROM portwatch_daily")
    return added, newest[0]["d"] if newest else None, stamp


# -- Census retail ------------------------------------------------------------

async def _retail_features(db: Any, estimates: List[census.RetailEstimate], published: date) -> None:
    by_code = {e.naics: e for e in estimates}
    firms = await db.query("SELECT ticker, sic FROM company_profile WHERE sic = ANY($1::int[])", sorted(SIC_TO_NAICS)) or []
    out = []
    for firm in firms:
        code = naics_for(firm["sic"], by_code)
        if code:
            out.append((firm["ticker"], published, RETAIL_FEATURE, by_code[code].yoy - by_code[TOTAL].yoy, "census_marts"))
    if out:
        await db.execute_many(_FEATURE_INSERT, out)


async def _store_release(db: Any, data: bytes, published: date, source_file: str) -> int:
    estimates = census.parse_release(await asyncio.to_thread(read_rows, data))
    period = max(e.period for e in estimates)
    if not census.usable_release(period, published):
        raise ValueError(f"{source_file}: dated {published}, not a release date for {period:%b %Y}")
    # Features before rows: the rows mark the release as done, so a failure between the two is retried rather than left without features.
    await _retail_features(db, estimates, published)
    await db.execute_many(_RETAIL_INSERT, [(period, e.naics, e.label, e.period, e.estimate, e.sales, e.sales_year_ago, published,
                                            source_file) for e in estimates])
    return len(estimates)


async def sync_census(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    held = {r["release_period"] for r in await db.query("SELECT DISTINCT release_period FROM census_retail_releases") or []}
    listing, _ = await _get(session, CENSUS_ARCHIVE_URL)
    added, bad = 0, []
    for item in census.archive_files(listing.decode("latin-1")):
        if item.period in held:
            continue
        await asyncio.sleep(REQUEST_PAUSE_SEC)
        try:
            data, _ = await _get(session, CENSUS_ARCHIVE_URL + item.name)
            added += await _store_release(db, data, item.file_date, item.name)
            held.add(item.period)
        except Exception as e:               # one unreadable release must not hold back the others
            swallowed("collector_macro.alt_data.census_file", e, logger)
            bad.append(item.name)
    data, headers = await _get(session, CENSUS_CURRENT_URL)
    period = census.release_period(await asyncio.to_thread(read_rows, data))
    if period not in held:
        modified = headers.get("Last-Modified")
        if not modified:
            raise RuntimeError("the current retail release carries no date")
        added += await _store_release(db, data, parsedate_to_datetime(modified).date(), "marts_current.xlsx")
    newest = await db.query("SELECT max(release_period) AS d FROM census_retail_releases")
    if bad:
        raise RuntimeError(f"{len(bad)} release file(s) unreadable: {', '.join(bad[:5])} ({added} rows added)")
    return added, newest[0]["d"] if newest else None, "releases read"


# -- GSCPI --------------------------------------------------------------------

async def sync_gscpi(session: Any, db: Any, today: date) -> Tuple[int, Optional[date], str]:
    data, _ = await _get(session, GSCPI_URL)
    points = gscpi.parse_vintages(data.decode("utf-8-sig"))
    before = await db.query("SELECT count(*) AS n FROM gscpi_vintages")
    await db.execute_many(_GSCPI_INSERT, [(p.vintage, p.month, p.value) for p in points])
    after = await db.query("SELECT count(*) AS n, max(month) AS d FROM gscpi_vintages")
    return int(after[0]["n"]) - int(before[0]["n"]), after[0]["d"], "vintage file read"


# -- the loop -----------------------------------------------------------------

async def run_forever() -> None:
    """Its own HTTP session, so a slow source never holds a connection the macro feed needs."""
    import aiohttp
    from shared.db import get_timescale
    from shared.utils.retry_sleep import next_delay

    await asyncio.sleep(330)
    timeout = aiohttp.ClientTimeout(total=120)
    failures = 0
    while True:
        try:
            feeds: Dict[str, Sync] = {"census_retail": sync_census, "gscpi": sync_gscpi}
            if portwatch_enabled():
                feeds["portwatch"] = sync_portwatch
            async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent": USER_AGENT}) as session:
                db = await get_timescale()
                results = [await run_feed(name, sync, session, db) for name, sync in feeds.items()]
            failures = 0 if all(results) else failures + 1
        except Exception as e:
            failures += 1
            swallowed("collector_macro.alt_data", e, logger)
        await asyncio.sleep(next_delay(failures, CHECK_INTERVAL_SEC))


__all__ = ["portwatch_enabled", "run_feed", "run_forever", "sync_census", "sync_gscpi", "sync_portwatch"]
