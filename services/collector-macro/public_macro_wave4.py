"""
services/collector-macro/public_macro_wave4.py

Async Wave 4-5 macro liquidity, nuclear power, housing, space-weather/storms/cables,
and cloud/AI outage feeds:
  - US Treasury Fiscal Data DTS (TGA closing cash, payroll taxes, debt interest) -> alt_series
  - NY Fed Markets API (ON RRP, Standing Repo Facility, Primary Dealers) -> alt_series
  - NRC Daily US Nuclear Reactor Status -> alt_series
  - Zillow Research ZHVI/ZORI & optional Redfin TSV -> alt_series
  - NOAA Space Weather Kp -> alt_series; NHC Active Hurricanes + Submarine Cables -> physical_hazard_events
  - Statuspage Live Cloud & AI Infrastructure Outages -> cloud_infra_outages

All 100% free & keyless. Loaded as a sibling task in `services/collector-macro/main.py`.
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
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_liquidity_credit as plc
from shared.utils import public_wave7 as pw7
from shared.utils import switches
from shared.utils.altdata_series import Point
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.retry_sleep import next_delay

logger = logging.getLogger("collector.macro.wave4")

PASS_INTERVAL_SEC = 4 * 3600
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"

DTS_CASH_URL = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/operating_cash_balance"
DTS_FLOWS_URL = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts/deposits_withdrawals_operating_cash"
NYFED_RRP_URL = "https://markets.newyorkfed.org/api/rp/reverserepo/propositions/search.json"
# The propositions search exists for reverse repos only: asked for repos it answered 400, and the repo amount read as zero.
NYFED_SRF_URL = "https://markets.newyorkfed.org/api/rp/results/search.json?operationTypes=Repo"
NYFED_PD_URL = "https://markets.newyorkfed.org/api/pd/get/SBN2024/timeseries/PDPOSGST-TOT.json"
NRC_STATUS_URL = "https://www.nrc.gov/reading-rm/doc-collections/event-status/reactor-status/PowerReactorStatusForLast365Days.txt"
ZILLOW_ZORI_URL = "https://files.zillowstatic.com/research/public_csvs/zori/Metro_zori_uc_sfrcondomfr_sm_month.csv"
ZILLOW_ZHVI_URL = "https://files.zillowstatic.com/research/public_csvs/zhvi/Metro_zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv"
NOAA_KP_URL = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json"
NHC_STORMS_URL = "https://www.nhc.noaa.gov/CurrentStorms.json"
SUBMARINE_CABLES_URL = "https://www.submarinecablemap.com/api/v3/cable/cable-geo.json"
TSA_PAX_URL = "https://www.tsa.gov/travel/passenger-volumes"
ERCOT_LMP_URL = "https://www.ercot.com/content/cdr/html/real_time_spp"
STEAM_PLAYERS_URL = "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"
APPLE_APPSTORE_URL = "https://rss.applemarketingtools.com/api/v2/us/apps/top-free/50/apps.json"

_STORED = """
    SELECT DISTINCT ON (series, obs_date) series, obs_date, value FROM alt_series
    WHERE feed = $1 AND obs_date BETWEEN $2 AND $3 ORDER BY series, obs_date, first_seen_at DESC
"""
_INSERT_ALT = (
    "INSERT INTO alt_series (feed, series, obs_date, value, backfill) "
    "VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING"
)

_UPSERT_HAZARD = """
    INSERT INTO physical_hazard_events (
        hazard_id, source, title, region, lat, lon, severity, event_date, details
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (hazard_id) DO UPDATE SET
        lat = COALESCE(EXCLUDED.lat, physical_hazard_events.lat),
        lon = COALESCE(EXCLUDED.lon, physical_hazard_events.lon),
        severity = EXCLUDED.severity,
        event_date = EXCLUDED.event_date,
        details = EXCLUDED.details,
        ingested_at = NOW()
"""

_UPSERT_OUTAGE = """
    INSERT INTO cloud_infra_outages (
        outage_id, provider, ticker, indicator, active_incidents, headline, observed_date
    ) VALUES ($1,$2,$3,$4,$5,$6,$7)
    ON CONFLICT (outage_id) DO UPDATE SET
        ticker = EXCLUDED.ticker,
        indicator = EXCLUDED.indicator,
        active_incidents = EXCLUDED.active_incidents,
        headline = EXCLUDED.headline,
        ingested_at = NOW()
"""


def _record_drop(site: str, reason: str) -> None:
    dropped(site, reason, logger)
    _collector_metrics("collector-macro").rejected(site)


async def store_points(db: Any, feed: str, points: List[Point], backfill: bool = False) -> int:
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
        await db.execute_many(_INSERT_ALT, [(feed, p.series, p.obs_date, p.value, backfill) for p in fresh])
    return len(fresh)


async def _fetch_fiscal_data_pages(
    session: aiohttp.ClientSession,
    url: str,
    since: str,
    page_size: int,
    timeout: aiohttp.ClientTimeout,
    *,
    drop_site: str,
    max_pages: int = 5,
) -> List[dict]:
    """Fetch paginated Treasury Fiscal Data rows, dropping a partial oldest day if truncated."""
    collected: List[dict] = []
    truncated = False
    for page in range(1, max_pages + 1):
        params = {
            "filter": f"record_date:gte:{since}",
            "page[size]": str(page_size),
            "page[number]": str(page),
            "sort": "-record_date",
        }
        async with session.get(url, params=params, timeout=timeout) as resp:
            if resp.status != 200:
                if page == 1:
                    _record_drop(drop_site, f"HTTP {resp.status}")
                    return []
                break
            payload = await resp.json(content_type=None)
        rows = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not rows:
            break
        collected.extend(rows)
        meta = payload.get("meta") if isinstance(payload, dict) else None
        total_pages = meta.get("total-pages") if isinstance(meta, dict) else None
        if total_pages is not None:
            try:
                if page >= int(total_pages):
                    break
            except (TypeError, ValueError) as _exc:
                # Paging then rests on the short-page check alone. Counted, because a
                # feed whose meta stops parsing would otherwise just quietly re-page.
                swallowed("collector_macro.wave4.total_pages", _exc, logger)
        if len(rows) < page_size:
            break
        if page == max_pages:
            truncated = True
    if truncated and collected:
        dates = {str(r.get("record_date") or "").strip() for r in collected if isinstance(r, dict)}
        dates.discard("")
        if len(dates) > 1:
            oldest = min(dates)
            collected = [r for r in collected if str(r.get("record_date") or "").strip() != oldest]
    return collected


async def poll_treasury_and_nyfed(db: Any, session: aiohttp.ClientSession) -> int:
    since = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%d")
    timeout = aiohttp.ClientTimeout(total=30)
    written = 0

    try:
        cash_rows = await _fetch_fiscal_data_pages(
            session,
            DTS_CASH_URL,
            since,
            200,
            timeout,
            drop_site="collector_macro.dts_cash_http",
        )
        if cash_rows:
            written += await store_points(db, "treasury_dts", plc.parse_treasury_dts_cash({"data": cash_rows}))
    except Exception as exc:
        swallowed("collector_macro.dts_cash", exc, logger)

    try:
        flow_rows = await _fetch_fiscal_data_pages(
            session,
            DTS_FLOWS_URL,
            since,
            500,
            timeout,
            drop_site="collector_macro.dts_flows_http",
        )
        if flow_rows:
            written += await store_points(db, "treasury_dts", plc.parse_treasury_dts_flows({"data": flow_rows}))
    except Exception as exc:
        swallowed("collector_macro.dts_flows", exc, logger)

    for url, prefix, site in (
        (NYFED_RRP_URL, "nyfed:on_rrp", "nyfed_rrp"),
        (NYFED_SRF_URL, "nyfed:srf", "nyfed_srf"),
    ):
        try:
            async with session.get(url, params={"startDate": since}, timeout=timeout) as resp:
                if resp.status == 200:
                    pts = plc.parse_nyfed_repo_ops(await resp.json(content_type=None), series_prefix=prefix)
                    written += await store_points(db, "nyfed_liquidity", pts)
                else:
                    _record_drop(f"collector_macro.{site}_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed(f"collector_macro.{site}", exc, logger)

    try:
        async with session.get(NYFED_PD_URL, timeout=timeout) as resp:
            if resp.status == 200:
                pts = plc.parse_nyfed_primary_dealers(await resp.json(content_type=None))[-30:]
                written += await store_points(db, "nyfed_liquidity", pts)
            else:
                _record_drop("collector_macro.nyfed_pd_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.nyfed_pd", exc, logger)

    return written


async def poll_nrc_nuclear(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=40)
    try:
        async with session.get(NRC_STATUS_URL, timeout=timeout) as resp:
            if resp.status != 200:
                _record_drop("collector_macro.nrc_http", f"HTTP {resp.status}")
                return 0
            text = await resp.text()
        pts = await asyncio.to_thread(plc.parse_nrc_reactor_status, text, max_days=30)
        return await store_points(db, "nrc_nuclear", pts)
    except Exception as exc:
        swallowed("collector_macro.nrc_nuclear", exc, logger)
        return 0


async def poll_housing(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=45)
    written = 0
    for url, metric in ((ZILLOW_ZORI_URL, "zori"), (ZILLOW_ZHVI_URL, "zhvi")):
        try:
            async with session.get(url, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop(f"collector_macro.zillow_{metric}_http", f"HTTP {resp.status}")
                    continue
                text = await resp.text()
            pts = await asyncio.to_thread(pchi.parse_zillow_csv, text, metric=metric)
            written += await store_points(db, "housing_markets", pts)
        except Exception as exc:
            swallowed(f"collector_macro.zillow_{metric}", exc, logger)

    redfin_url = os.getenv("REDFIN_HOUSING_TSV_URL", "").strip()
    if redfin_url:
        try:
            async with session.get(redfin_url, timeout=timeout) as resp:
                if resp.status == 200:
                    pts = await asyncio.to_thread(pchi.parse_redfin_tsv, await resp.text())
                    written += await store_points(db, "housing_markets", pts)
                else:
                    _record_drop("collector_macro.redfin_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_macro.redfin", exc, logger)
    return written


async def poll_space_storms_cables_and_cloud(db: Any, session: aiohttp.ClientSession) -> int:
    timeout = aiohttp.ClientTimeout(total=30)
    today = datetime.now(timezone.utc).date()
    written = 0

    # 1. NOAA Space Weather planetary Kp index
    try:
        async with session.get(NOAA_KP_URL, timeout=timeout) as resp:
            if resp.status == 200:
                pts = pchi.parse_noaa_kp_index(await resp.json(content_type=None))
                written += await store_points(db, "space_weather", pts)
            else:
                _record_drop("collector_macro.noaa_kp_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.noaa_kp", exc, logger)

    # 2. NHC Active Tropical Storms
    try:
        async with session.get(NHC_STORMS_URL, timeout=timeout) as resp:
            if resp.status == 200:
                rows = pchi.parse_nhc_active_storms(await resp.json(content_type=None))
                if rows:
                    await db.execute_many(
                        _UPSERT_HAZARD,
                        [
                            (
                                r["hazard_id"], r["source"], r["title"], r["region"],
                                r["lat"], r["lon"], r["severity"], r["event_date"], r["details"],
                            )
                            for r in rows
                        ],
                    )
                    written += len(rows)
            else:
                _record_drop("collector_macro.nhc_storms_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.nhc_storms", exc, logger)

    # 3. TeleGeography Submarine Cable catalog (bounded to first 120 cables)
    try:
        async with session.get(SUBMARINE_CABLES_URL, timeout=aiohttp.ClientTimeout(total=45)) as resp:
            if resp.status == 200:
                rows = (await asyncio.to_thread(pchi.parse_submarine_cables_geojson, await resp.json(content_type=None)))[:120]
                if rows:
                    await db.execute_many(
                        _UPSERT_HAZARD,
                        [
                            (
                                r["hazard_id"], r["source"], r["title"], r["region"],
                                r["lat"], r["lon"], r["severity"], r["event_date"], r["details"],
                            )
                            for r in rows
                        ],
                    )
                    written += len(rows)
            else:
                _record_drop("collector_macro.submarine_cables_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.submarine_cables", exc, logger)

    # 4. Cloud & AI Statuspage live outages
    datadog = (("Datadog", "DDOG", pchi.DATADOG_STATUS_URL),) if switches.set_on(switches.DATADOG_STATUS) else ()
    for provider, ticker, url in (*pchi.TRACKED_STATUSPAGES, *datadog):
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    _record_drop(f"collector_macro.statuspage.{provider.lower()}_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
                snap = pchi.parse_statuspage_summary(
                    pchi.datadog_as_statuspage(payload) if url == pchi.DATADOG_STATUS_URL else payload,
                    provider=provider,
                    ticker=ticker,
                    observed_on=today,
                )
            await db.execute_many(
                _UPSERT_OUTAGE,
                [
                    (
                        snap["outage_id"], snap["provider"], snap["ticker"],
                        snap["indicator"], snap["active_incidents"], snap["headline"], snap["observed_date"],
                    )
                ],
            )
            written += 1
        except Exception as exc:
            swallowed(f"collector_macro.statuspage.{provider.lower()}", exc, logger)

    return written


async def poll_wave7_real_economy(db: Any, session: aiohttp.ClientSession) -> int:
    """Poll Wave 7 real-economy feeds: TSA daily pax, ERCOT LMP, Steam players, Apple App Store, optional STB rail."""
    timeout = aiohttp.ClientTimeout(total=30)
    today = datetime.now(timezone.utc).date()
    written = 0

    # 1. TSA Daily Checkpoint Passenger Volumes
    try:
        async with session.get(TSA_PAX_URL, timeout=timeout) as resp:
            if resp.status == 200:
                pts = await asyncio.to_thread(pw7.parse_tsa_passenger_html, await resp.text(), max_days=30)
                written += await store_points(db, "tsa_travel", pts)
            else:
                _record_drop("collector_macro.tsa_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.tsa_travel", exc, logger)

    # 2. ERCOT Real-Time Wholesale Power Prices (LMP $/MWh)
    try:
        async with session.get(ERCOT_LMP_URL, timeout=timeout) as resp:
            if resp.status == 200:
                pts = await asyncio.to_thread(pw7.parse_ercot_lmp_html, await resp.text(), obs_date=today)
                written += await store_points(db, "lmp_power", pts)
            else:
                _record_drop("collector_macro.ercot_lmp_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.ercot_lmp", exc, logger)

    # 3. Steam Concurrent Player Counts for tracked listed publishers
    for appid, slug, ticker in pw7.TRACKED_STEAM_APPS:
        try:
            async with session.get(STEAM_PLAYERS_URL, params={"appid": str(appid)}, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                if resp.status != 200:
                    _record_drop(f"collector_macro.steam.{slug}_http", f"HTTP {resp.status}")
                    continue
                pts = pw7.parse_steam_current_players(
                    await resp.json(content_type=None),
                    game_slug=slug,
                    ticker=ticker,
                    obs_date=today,
                )
            written += await store_points(db, "steam_players", pts)
        except Exception as exc:
            swallowed(f"collector_macro.steam.{slug}", exc, logger)
        await asyncio.sleep(0.2)

    # 4. Apple App Store Top-Free US Apps RSS (listed consumer tech brands)
    try:
        async with session.get(APPLE_APPSTORE_URL, timeout=timeout) as resp:
            if resp.status == 200:
                pts = pw7.parse_apple_appstore_rss(await resp.json(content_type=None), obs_date=today)
                written += await store_points(db, "consumer_apps", pts)
            else:
                _record_drop("collector_macro.appstore_http", f"HTTP {resp.status}")
    except Exception as exc:
        swallowed("collector_macro.appstore", exc, logger)

    # 5. Optional STB Weekly Class I Freight Rail CSV
    stb_url = os.getenv("STB_RAIL_CSV_URL", "").strip()
    if stb_url:
        try:
            async with session.get(stb_url, timeout=timeout) as resp:
                if resp.status == 200:
                    pts = await asyncio.to_thread(pw7.parse_stb_rail_csv, await resp.text())
                    written += await store_points(db, "stb_rail", pts)
                else:
                    _record_drop("collector_macro.stb_rail_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_macro.stb_rail", exc, logger)

    return written


async def run_once(db: Any, session: aiohttp.ClientSession) -> int:
    total = 0
    total += await poll_treasury_and_nyfed(db, session)
    total += await poll_nrc_nuclear(db, session)
    total += await poll_housing(db, session)
    total += await poll_space_storms_cables_and_cloud(db, session)
    total += await poll_wave7_real_economy(db, session)
    return total


async def run_forever() -> None:
    failures = 0
    while True:
        try:
            db = await get_timescale()
            async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}) as session:
                written = await run_once(db, session)
            if written:
                _collector_metrics("collector-macro").ingested(count=written, source="public_macro_wave4")
            logger.info("Public macro Wave 4-5 pass complete: %s records/points stored.", written)
            failures = 0
        except Exception as exc:
            failures += 1
            swallowed("collector_macro.wave4", exc, logger)
        await asyncio.sleep(next_delay(failures, PASS_INTERVAL_SEC))
