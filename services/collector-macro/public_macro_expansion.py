"""
services/collector-macro/public_macro_expansion.py

Async macro/physical/developer-adoption expansion feeds writing into `alt_series`:
  - eia_grid / eia_natgas: EIA API v2 hourly RTO electricity demand + weekly natgas storage (optional EIA_API_KEY)
  - hf_models / pypi_downloads / github_stars: AI & cloud developer adoption (keyless, optional GITHUB_TOKEN)
  - usgs_water / usda_crops: USGS river freight water levels (keyless) + USDA NASS crops (optional USDA_NASS_API_KEY)
  - defillama_stables / defillama_fees: DeFiLlama stablecoin net mint/burn & protocol revenue (keyless)

Loaded as a sibling task in `services/collector-macro/main.py`.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
from datetime import datetime, timedelta, timezone
from typing import Any, List

import aiohttp

from shared.db import get_timescale
from shared.utils import public_physical_dev as ppd
from shared.utils.altdata_series import Point
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.retry_sleep import next_delay

logger = logging.getLogger("collector.macro.public_expansion")


def _record_drop(site: str, reason: str) -> None:
    dropped(site, reason, logger)
    _collector_metrics("collector-macro").rejected(site)

PASS_INTERVAL_SEC = 6 * 3600
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"

EIA_RTO_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"
EIA_NATGAS_URL = "https://api.eia.gov/v2/natural-gas/stor/wkly/data/"
HF_MODELS_URL = "https://huggingface.co/api/models"
PYPI_RECENT_URL = "https://pypistats.org/api/packages/{pkg}/recent"
GITHUB_REPO_URL = "https://api.github.com/repos/{repo}"
USGS_IV_URL = "https://waterservices.usgs.gov/nwis/iv/"
USGS_OGC_LATEST_URL = "https://api.waterdata.usgs.gov/ogcapi/v0/collections/latest-continuous/items"
USDA_QUICKSTATS_URL = "https://quickstats.nass.usda.gov/api/api_GET/"
DEFILLAMA_STABLES_URL = "https://stablecoins.llama.fi/stablecoins"
DEFILLAMA_FEES_URL = "https://api.llama.fi/overview/fees"

_STORED = """
    SELECT DISTINCT ON (series, obs_date) series, obs_date, value FROM alt_series
    WHERE feed = $1 AND obs_date BETWEEN $2 AND $3 ORDER BY series, obs_date, first_seen_at DESC
"""
_INSERT = (
    "INSERT INTO alt_series (feed, series, obs_date, value, backfill) "
    "VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"
)


async def store_points(db: Any, feed: str, points: List[Point], backfill: bool = False) -> int:
    """Persist only new or revised deduplicated observations into `alt_series`."""
    if not points:
        return 0
    deduped = list({(p.series, p.obs_date): p for p in points}.values())
    days = [p.obs_date for p in deduped]
    held = {
        (r["series"], r["obs_date"]): float(r["value"])
        for r in (await db.query(_STORED, feed, min(days), max(days)) or [])
    }
    fresh = [
        p for p in deduped
        if (p.series, p.obs_date) not in held
        or not math.isclose(held[(p.series, p.obs_date)], p.value, rel_tol=1e-9, abs_tol=1e-6)
    ]
    if fresh:
        await db.execute_many(_INSERT, [(feed, p.series, p.obs_date, p.value, backfill) for p in fresh])
    return len(fresh)


async def poll_eia_grid_and_natgas(db: Any, session: aiohttp.ClientSession) -> int:
    api_key = os.getenv("EIA_API_KEY", "").strip()
    if not api_key:
        _record_drop("collector_macro.eia_v2_missing_key", "EIA_API_KEY unset")
        return 0
    written = 0
    start = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%dT00")
    timeout = aiohttp.ClientTimeout(total=30)

    for rto, _label in ppd.EIA_RTO_REGIONS:
        try:
            params = {
                "api_key": api_key,
                "frequency": "hourly",
                "data[0]": "value",
                "facets[respondent][]": rto,
                "facets[type][]": "D",
                "start": start,
                "sort[0][column]": "period",
                "sort[0][direction]": "desc",
                "length": "200",
            }
            async with session.get(EIA_RTO_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_macro.eia_rto_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            written += await store_points(db, "eia_grid", ppd.parse_eia_rto_demand(payload))
        except Exception as exc:
            swallowed("collector_macro.eia_rto", exc, logger)
        await asyncio.sleep(0.5)

    try:
        params = {
            "api_key": api_key,
            "frequency": "weekly",
            "data[0]": "value",
            "facets[duoarea][]": "R48",
            "sort[0][column]": "period",
            "sort[0][direction]": "desc",
            "length": "60",
        }
        async with session.get(EIA_NATGAS_URL, params=params, timeout=timeout) as resp:
            if resp.status == 200:
                payload = await resp.json(content_type=None)
                written += await store_points(db, "eia_natgas", ppd.parse_eia_natgas_storage(payload))
            else:
                _record_drop("collector_macro.eia_natgas_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.eia_natgas", exc, logger)

    return written


async def poll_dev_adoption(db: Any, session: aiohttp.ClientSession) -> int:
    today = datetime.now(timezone.utc).date()
    timeout = aiohttp.ClientTimeout(total=25)
    written = 0

    # 1. Hugging Face Hub models per AI org (keyless)
    hf_points: List[Point] = []
    for org, ticker in ppd.HF_TRACKED_ORGS:
        try:
            async with session.get(
                HF_MODELS_URL,
                params={"author": org, "sort": "downloads", "direction": "-1", "limit": "50"},
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_macro.hf_models_http", f"HTTP {resp.status}")
                    continue
                models = await resp.json(content_type=None)
            hf_points.extend(ppd.parse_hf_org_models(models, org=org, ticker=ticker, obs_date=today))
        except Exception as exc:
            swallowed("collector_macro.hf_models", exc, logger)
        await asyncio.sleep(0.6)
    written += await store_points(db, "hf_models", hf_points)

    # 2. PyPI Stats recent downloads (keyless)
    pypi_points: List[Point] = []
    for pkg, ticker in ppd.PYPI_TRACKED_PACKAGES:
        try:
            async with session.get(PYPI_RECENT_URL.format(pkg=pkg), timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_macro.pypi_stats_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            pypi_points.extend(ppd.parse_pypi_recent(payload, package=pkg, ticker=ticker, obs_date=today))
        except Exception as exc:
            swallowed("collector_macro.pypi_stats", exc, logger)
        await asyncio.sleep(0.8)
    written += await store_points(db, "pypi_downloads", pypi_points)

    # 3. GitHub repo adoption (keyless 60 req/hr or authenticated with GITHUB_TOKEN)
    gh_headers = {"Accept": "application/vnd.github+json"}
    gh_token = os.getenv("GITHUB_TOKEN", "").strip()
    if gh_token:
        gh_headers["Authorization"] = f"Bearer {gh_token}"
    gh_points: List[Point] = []
    for repo, ticker in ppd.GITHUB_TRACKED_REPOS:
        try:
            async with session.get(GITHUB_REPO_URL.format(repo=repo), headers=gh_headers, timeout=timeout) as resp:
                if resp.status == 403:
                    _record_drop("collector_macro.github_rate_limit", "HTTP 403")
                    break
                if resp.status != 200:
                    _record_drop("collector_macro.github_stats_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            gh_points.extend(ppd.parse_github_repo_stats(payload, repo=repo, ticker=ticker, obs_date=today))
        except Exception as exc:
            swallowed("collector_macro.github_stats", exc, logger)
        await asyncio.sleep(0.5)
    written += await store_points(db, "github_stars", gh_points)

    return written


async def poll_usgs_and_usda(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    written = 0

    # 1. USGS river water levels (keyless): prefer official USGS OGC API, fallback to legacy NWIS.
    usgs_pts: List[Point] = []
    for site_no, _, _, _ in ppd.USGS_RIVER_GAUGES:
        try:
            async with session.get(
                USGS_OGC_LATEST_URL,
                params={"monitoring_location_id": f"USGS-{site_no}", "f": "json", "limit": "10"},
                timeout=timeout,
            ) as resp:
                if resp.status == 200:
                    usgs_pts.extend(ppd.parse_usgs_water_iv(await resp.json(content_type=None)))
                else:
                    _record_drop("collector_macro.usgs_ogc_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_macro.usgs_ogc", exc, logger)
        await asyncio.sleep(0.2)
    if usgs_pts:
        written += await store_points(db, "usgs_water", usgs_pts)
    else:
        try:
            sites = ",".join(s for s, _, _, _ in ppd.USGS_RIVER_GAUGES)
            params = {"format": "json", "sites": sites, "parameterCd": "00065", "period": "P3D"}
            async with session.get(USGS_IV_URL, params=params, timeout=timeout) as resp:
                if resp.status == 200:
                    written += await store_points(db, "usgs_water", ppd.parse_usgs_water_iv(await resp.json(content_type=None)))
                else:
                    _record_drop("collector_macro.usgs_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_macro.usgs_water", exc, logger)

    # 2. USDA NASS Crop Progress (optional free key)
    usda_key = os.getenv("USDA_NASS_API_KEY", "").strip()
    if usda_key:
        year = datetime.now(timezone.utc).year
        for commodity in ("CORN", "SOYBEANS", "WHEAT"):
            try:
                params = {
                    "key": usda_key,
                    "commodity_desc": commodity,
                    "statisticcat_desc": "CONDITION",
                    "agg_level_desc": "NATIONAL",
                    "year": str(year),
                    "format": "JSON",
                }
                async with session.get(USDA_QUICKSTATS_URL, params=params, timeout=timeout) as resp:
                    if resp.status != 200:
                        _record_drop("collector_macro.usda_crops_http", f"HTTP {resp.status}")
                        continue
                    payload = await resp.json(content_type=None)
                written += await store_points(db, "usda_crops", ppd.parse_usda_crop_progress(payload))
            except Exception as exc:
                swallowed("collector_macro.usda_crops", exc, logger)
            await asyncio.sleep(0.8)
    else:
        _record_drop("collector_macro.usda_missing_key", "USDA_NASS_API_KEY unset")

    return written


async def poll_defillama(db: Any, session: aiohttp.ClientSession) -> int:
    today = datetime.now(timezone.utc).date()
    timeout = aiohttp.ClientTimeout(total=30)
    written = 0

    try:
        async with session.get(DEFILLAMA_STABLES_URL, params={"includePrices": "false"}, timeout=timeout) as resp:
            if resp.status == 200:
                payload = await resp.json(content_type=None)
                written += await store_points(db, "defillama_stables", ppd.parse_defillama_stablecoins(payload, obs_date=today))
            else:
                _record_drop("collector_macro.defillama_stables_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.defillama_stables", exc, logger)

    try:
        async with session.get(DEFILLAMA_FEES_URL, params={"excludeTotalDataChart": "true", "excludeTotalDataChartBreakdown": "true"}, timeout=timeout) as resp:
            if resp.status == 200:
                payload = await resp.json(content_type=None)
                written += await store_points(db, "defillama_fees", ppd.parse_defillama_fees(payload, obs_date=today))
            else:
                _record_drop("collector_macro.defillama_fees_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.defillama_fees", exc, logger)

    return written


async def run_once(db: Any, session: aiohttp.ClientSession) -> int:
    total = 0
    total += await poll_eia_grid_and_natgas(db, session)
    total += await poll_dev_adoption(db, session)
    total += await poll_usgs_and_usda(db, session)
    total += await poll_defillama(db, session)
    return total


async def run_forever() -> None:
    """Periodic loop for physical, AI-dev, and digital-liquidity public datasets."""
    failures = 0
    while True:
        try:
            db = await get_timescale()
            async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}) as session:
                written = await run_once(db, session)
            if written:
                _collector_metrics("collector-macro").ingested(count=written, source="public_macro_expansion")
            logger.info("Public macro expansion pass complete: %s new alt_series points.", written)
            failures = 0
        except Exception as exc:
            failures += 1
            swallowed("collector_macro.public_expansion", exc, logger)
        await asyncio.sleep(next_delay(failures, PASS_INTERVAL_SEC))
