"""
services/collector-filings/public_corp_expansion.py

Async public corporate, consumer, safety, workforce, and innovation passes for
`collector-filings`:
  - CFPB consumer complaints + 90-day velocity z-score (keyless)
  - SEC DEF 14A / Pay-versus-Performance (`ecd` XBRL in companyfacts, strictly via `sec_slot()`)
  - NHTSA vehicle recalls + openFDA drug/device/food enforcement recalls (keyless)
  - DOL H-1B LCA & State WARN Act layoff CSV notices (optional configured public CSV URLs)
  - FCC Equipment Authorizations (FCC ID) & USPTO PatentsView grants (optional PATENTSVIEW_API_KEY)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

import aiohttp

from shared.db import get_timescale
from shared.utils import public_consumer_corp as pcc
from shared.utils import switches
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.retry_sleep import next_delay
from shared.utils.sec_rate import sec_slot
from shared.utils.switches import CFPB_ZERO_DAYS, set_on

logger = logging.getLogger("collector.filings.public_expansion")


def _record_drop(site: str, reason: str) -> None:
    dropped(site, reason, logger)
    _collector_metrics("collector-filings").rejected(site)

PASS_INTERVAL_SEC = 12 * 3600
USER_AGENT = "Sentinel-Intelligence-Platform/1.0"
MAX_COMPANYFACTS_BYTES = 12 * 1024 * 1024

_CFPB_CURSOR_KEY = "sentinel:cursor:cfpb_companies"
_EXEC_COMP_CURSOR_KEY = "sentinel:cursor:exec_comp_xbrl"
_CFPB_CURSOR = 0

# The bridge reads 28 days back; a week more gives the oldest of them a baseline.
CFPB_COUNT_DAYS = 35
CFPB_API_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
SEC_COMPANYFACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json"
NHTSA_RECALLS_URL = "https://api.nhtsa.gov/recalls/recallsByVehicle"
OPENFDA_ENFORCEMENT_URL = "https://api.fda.gov/{kind}/enforcement.json"
PATENTSVIEW_URL = "https://search.patentsview.org/api/v1/patent/"

TRACKED_NHTSA_MAKES: Tuple[Tuple[str, str], ...] = (
    ("TESLA", "MODEL Y"),
    ("TESLA", "MODEL 3"),
    ("FORD", "F-150"),
    ("CHEVROLET", "SILVERADO 1500"),
    ("TOYOTA", "RAV4"),
    ("RIVIAN", "R1S"),
)

TRACKED_PATENT_ORGS: Tuple[str, ...] = (
    "NVIDIA Corporation",
    "Apple Inc.",
    "Meta Platforms, Inc.",
    "Microsoft Technology Licensing, LLC",
    "Alphabet Inc.",
    "Axon Enterprise, Inc.",
)

_UPSERT_CFPB = """
    INSERT INTO cfpb_complaints_daily (
        day, ticker, company_name, product, complaint_count, timely_pct, velocity_z
    ) VALUES ($1,$2,$3,$4,$5,$6,$7)
    ON CONFLICT (day, ticker, product) DO UPDATE SET
        complaint_count = EXCLUDED.complaint_count,
        timely_pct = COALESCE(EXCLUDED.timely_pct, cfpb_complaints_daily.timely_pct),
        velocity_z = EXCLUDED.velocity_z,
        ingested_at = NOW()
"""

_UPSERT_EXEC_COMP = """
    INSERT INTO executive_comp_proxy (
        ticker, cik, fiscal_year, ceo_name, ceo_comp_usd, median_worker_usd,
        pay_ratio, say_on_pay_for_pct, filed_date, accession
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (ticker, fiscal_year) DO UPDATE SET
        ceo_comp_usd = COALESCE(EXCLUDED.ceo_comp_usd, executive_comp_proxy.ceo_comp_usd),
        median_worker_usd = COALESCE(EXCLUDED.median_worker_usd, executive_comp_proxy.median_worker_usd),
        pay_ratio = COALESCE(EXCLUDED.pay_ratio, executive_comp_proxy.pay_ratio),
        say_on_pay_for_pct = COALESCE(EXCLUDED.say_on_pay_for_pct, executive_comp_proxy.say_on_pay_for_pct),
        filed_date = COALESCE(EXCLUDED.filed_date, executive_comp_proxy.filed_date),
        accession = COALESCE(EXCLUDED.accession, executive_comp_proxy.accession),
        ingested_at = NOW()
"""

_UPSERT_RECALL = """
    INSERT INTO product_safety_recalls (
        recall_id, source, ticker, company_name, category,
        hazard_summary, affected_units, recall_date, severity
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (recall_id) DO UPDATE SET
        ticker = COALESCE(EXCLUDED.ticker, product_safety_recalls.ticker),
        affected_units = COALESCE(EXCLUDED.affected_units, product_safety_recalls.affected_units),
        severity = EXCLUDED.severity,
        recall_date = COALESCE(EXCLUDED.recall_date, product_safety_recalls.recall_date),
        ingested_at = NOW()
"""

_UPSERT_WORKFORCE = """
    INSERT INTO workforce_signals (
        record_id, source, ticker, company_name, state, city,
        headcount, wage_median_usd, effective_date, kind
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (record_id) DO UPDATE SET
        headcount = COALESCE(EXCLUDED.headcount, workforce_signals.headcount),
        wage_median_usd = COALESCE(EXCLUDED.wage_median_usd, workforce_signals.wage_median_usd),
        ingested_at = NOW()
"""

_UPSERT_INNOVATION = """
    INSERT INTO innovation_filings (
        filing_id, source, ticker, assignee, title, category, filed_date
    ) VALUES ($1,$2,$3,$4,$5,$6,$7)
    ON CONFLICT (filing_id) DO UPDATE SET
        ticker = COALESCE(EXCLUDED.ticker, innovation_filings.ticker),
        title = EXCLUDED.title,
        ingested_at = NOW()
"""


async def _load_cursor(raw_redis: Any, key: str, fallback: int) -> int:
    if raw_redis is None:
        return fallback
    try:
        val = await raw_redis.get(key)
        if val is None:
            return fallback
        if isinstance(val, bytes):
            val = val.decode("utf-8", "replace")
        return int(val)
    except Exception as exc:
        swallowed("collector_filings.cursor_load", exc, logger)
        return fallback


async def _save_cursor(raw_redis: Any, key: str, value: int) -> None:
    if raw_redis is None:
        return
    try:
        await raw_redis.set(key, str(int(value)))
    except Exception as exc:
        swallowed("collector_filings.cursor_save", exc, logger)


def _drop_truncated_cfpb_boundary_day(payload: Any) -> Any:
    """When CFPB returns a full 500-hit page, drop the oldest partial date."""
    if not isinstance(payload, dict):
        return payload
    hits_box = payload.get("hits")
    is_es = isinstance(hits_box, dict) and isinstance(hits_box.get("hits"), list)
    hits = hits_box["hits"] if is_es else payload.get("results")
    if not isinstance(hits, list) or len(hits) < 500:
        return payload
    dates = set()
    for item in hits:
        src = item.get("_source") if isinstance(item, dict) and isinstance(item.get("_source"), dict) else item
        if isinstance(src, dict):
            day = str(src.get("date_received") or "").strip()[:10]
            if day:
                dates.add(day)
    if len(dates) <= 1:
        return payload
    oldest = min(dates)
    filtered = []
    for item in hits:
        src = item.get("_source") if isinstance(item, dict) and isinstance(item.get("_source"), dict) else item
        day = str(src.get("date_received") or "").strip()[:10] if isinstance(src, dict) else ""
        if day != oldest:
            filtered.append(item)
    out = dict(payload)
    if is_es:
        out["hits"] = {**hits_box, "hits": filtered}
    else:
        out["results"] = filtered
    return out


async def _read_json_capped(resp: Any, max_bytes: int) -> Optional[Any]:
    """Read a JSON response body up to `max_bytes`, returning None if oversized."""
    headers = getattr(resp, "headers", None) or {}
    cl = headers.get("Content-Length") or headers.get("content-length")
    if cl is not None:
        try:
            if int(cl) > max_bytes:
                return None
        except (TypeError, ValueError) as _exc:
            # A header that is not a number leaves the body-length cap below as the
            # only size guard, so a feed sending junk here must not do it unseen.
            swallowed("collector_filings.public_corp_expansion.content_length", _exc, logger)
    content = getattr(resp, "content", None)
    iter_chunked = getattr(content, "iter_chunked", None) if content is not None else None
    if callable(iter_chunked):
        buf = bytearray()
        async for chunk in iter_chunked(1 << 16):
            buf.extend(chunk)
            if len(buf) > max_bytes:
                return None
        return await asyncio.to_thread(json.loads, bytes(buf))
    read_fn = getattr(content, "read", None) if content is not None else None
    if callable(read_fn):
        body = await read_fn(max_bytes + 1)
        if len(body) > max_bytes:
            return None
        return await asyncio.to_thread(json.loads, body)
    return await resp.json(content_type=None)


def _cfpb_page_is_full(payload: Any) -> bool:
    hits = payload.get("hits") if isinstance(payload, dict) else None
    return isinstance(hits, dict) and isinstance(hits.get("hits"), list) and len(hits["hits"]) >= 500


async def _cfpb_daily_counts(session: aiohttp.ClientSession, company: str, timeout: aiohttp.ClientTimeout) -> Optional[Dict[date, Dict[str, int]]]:
    """Complaints per product for each of the last CFPB_COUNT_DAYS days, one small request a day. None unless every day answered: a missing
    day would read as a day without complaints."""
    today = datetime.now(timezone.utc).date()
    out: Dict[date, Dict[str, int]] = {}
    for back in range(CFPB_COUNT_DAYS, 0, -1):
        day = today - timedelta(days=back)
        await asyncio.sleep(0.6)
        params = {"company": company, "date_received_min": day.isoformat(), "date_received_max": (day + timedelta(days=1)).isoformat(), "size": "0"}
        async with session.get(CFPB_API_URL, params=params, timeout=timeout) as resp:
            counts = pcc.cfpb_product_counts(await resp.json(content_type=None)) if resp.status == 200 else None
        if counts is None:
            _record_drop("collector_filings.cfpb_counts", f"{day}: HTTP {resp.status}")
            return None
        out[day] = counts
    return out


async def poll_cfpb_complaints(
    db: Any,
    session: aiohttp.ClientSession,
    raw_redis: Any = None,
) -> int:
    """Fetch last 90 days of CFPB complaints, rotating across all tracked firms."""
    global _CFPB_CURSOR
    since = (datetime.now(timezone.utc) - timedelta(days=90)).strftime("%Y-%m-%d")
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    companies = list(pcc.CFPB_COMPANY_TICKERS.keys())
    if not companies:
        return 0
    cursor = await _load_cursor(raw_redis, _CFPB_CURSOR_KEY, _CFPB_CURSOR)
    start = cursor % len(companies)
    batch_size = min(16, len(companies))
    batch = [companies[(start + i) % len(companies)] for i in range(batch_size)]
    next_cursor = (start + batch_size) % len(companies)
    _CFPB_CURSOR = next_cursor
    await _save_cursor(raw_redis, _CFPB_CURSOR_KEY, next_cursor)

    for company in batch:
        try:
            params = {
                "company": company,
                "date_received_min": since,
                "size": "500",
                "sort": "created_date_desc",
                "no_aggs": "true",
            }
            async with session.get(CFPB_API_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.cfpb_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            filtered = _drop_truncated_cfpb_boundary_day(payload)
            rows = await asyncio.to_thread(pcc.parse_cfpb_complaints, filtered)
            # A full page is only the newest few days of a large bank, too few for a baseline: count its days instead.
            if _cfpb_page_is_full(payload):
                timely = {(r["day"], r["product"]): r["timely_pct"] for r in rows}
                daily = await _cfpb_daily_counts(session, company, timeout)
                if daily is not None:
                    rows = [{**r, "timely_pct": timely.get((r["day"], r["product"]))} for r in pcc.cfpb_rows_from_counts(company, daily)]
            elif set_on(CFPB_ZERO_DAYS):
                rows = pcc.cfpb_with_quiet_days(company, rows, date.fromisoformat(since))
            if rows:
                await db.execute_many(
                    _UPSERT_CFPB,
                    [
                        (
                            r["day"], r["ticker"], r["company_name"], r["product"],
                            r["complaint_count"], r["timely_pct"], r["velocity_z"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_filings.cfpb", exc, logger)
        await asyncio.sleep(0.6)
    return stored


_PRIORITY_TICKERS: Tuple[str, ...] = (
    "NVDA", "AAPL", "MSFT", "GOOGL", "AMZN", "META", "TSLA", "JPM", "BAC", "WFC",
    "GS", "MS", "UNH", "LLY", "PFE", "XOM", "CVX", "BA", "LMT", "RTX",
    "NOC", "GD", "INTC", "AMD", "AVGO", "NFLX", "DIS", "WMT", "COST", "PLTR",
    "AXON", "COIN", "HOOD", "WAL", "ZION", "KEY", "CFG", "FITB", "HBAN", "MSI",
)
_PRIORITY_SET = frozenset(_PRIORITY_TICKERS)
_EXEC_COMP_CURSOR = 0


def select_rotating_cik_batch(
    cik_ticker_map: Dict[str, str],
    max_companies: int,
    cursor: int,
) -> Tuple[List[Tuple[str, str]], int]:
    """Order priority mega-caps first, then rotate smoothly across the full SEC CIK registry."""
    if not cik_ticker_map or max_companies <= 0:
        return ([], 0)
    priority: List[Tuple[str, str]] = []
    rest: List[Tuple[str, str]] = []
    for raw_cik, tk in sorted(cik_ticker_map.items(), key=lambda kv: str(kv[1]).upper()):
        pair = (str(raw_cik), str(tk).upper())
        if pair[1] in _PRIORITY_SET:
            priority.append(pair)
        else:
            rest.append(pair)
    ordered = priority + rest
    n = len(ordered)
    if n <= max_companies:
        return (ordered, 0)
    start = cursor % n
    batch = [ordered[(start + i) % n] for i in range(max_companies)]
    return (batch, (start + max_companies) % n)


async def poll_exec_comp_xbrl(
    db: Any,
    session: aiohttp.ClientSession,
    sec_headers: Dict[str, str],
    cik_ticker_map: Dict[str, str],
    max_companies: int = 30,
    raw_redis: Any = None,
) -> int:
    """Pull SEC `ecd` XBRL CEO pay & pay-ratio facts via `sec_slot()` with rotating coverage."""
    global _EXEC_COMP_CURSOR
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0
    cursor = await _load_cursor(raw_redis, _EXEC_COMP_CURSOR_KEY, _EXEC_COMP_CURSOR)
    items, _EXEC_COMP_CURSOR = select_rotating_cik_batch(cik_ticker_map, max_companies, cursor)
    await _save_cursor(raw_redis, _EXEC_COMP_CURSOR_KEY, _EXEC_COMP_CURSOR)
    for raw_cik, ticker in items:
        cik = str(raw_cik).strip().zfill(10)
        if not cik.isdigit():
            continue
        try:
            await sec_slot()
            async with session.get(
                SEC_COMPANYFACTS_URL.format(cik=cik),
                headers=sec_headers,
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.exec_comp_http", f"{ticker}:HTTP {resp.status}")
                    continue
                payload = await _read_json_capped(resp, MAX_COMPANYFACTS_BYTES)
                if payload is None:
                    _record_drop("collector_filings.exec_comp_oversize", f"{ticker}:>{MAX_COMPANYFACTS_BYTES}B")
                    continue
            rows = await asyncio.to_thread(pcc.parse_def14a_exec_pay, payload, ticker=ticker, cik=cik)
            if rows:
                await db.execute_many(
                    _UPSERT_EXEC_COMP,
                    [
                        (
                            r["ticker"], r["cik"], r["fiscal_year"], r["ceo_name"],
                            r["ceo_comp_usd"], r["median_worker_usd"], r["pay_ratio"],
                            r["say_on_pay_for_pct"], r["filed_date"], r["accession"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_filings.exec_comp", exc, logger)
    return stored


def _no_recalls(body: str) -> bool:
    """NHTSA answers 400 for a model year without recalls, with an empty list in the body."""
    try:
        answer = json.loads(body)
    except ValueError:
        return False
    return isinstance(answer, dict) and answer.get("results") == []


async def poll_safety_recalls(db: Any, session: aiohttp.ClientSession) -> int:
    """Fetch recent NHTSA vehicle recalls and openFDA drug/device/food enforcement recalls."""
    timeout = aiohttp.ClientTimeout(total=30)
    year = datetime.now(timezone.utc).year
    stored = 0

    for make, model in TRACKED_NHTSA_MAKES:
        for yr in (year, year - 1):
            try:
                async with session.get(
                    NHTSA_RECALLS_URL,
                    params={"make": make, "model": model, "modelYear": str(yr)},
                    timeout=timeout,
                ) as resp:
                    if resp.status == 400 and _no_recalls(await resp.text()):
                        continue
                    if resp.status != 200:
                        _record_drop("collector_filings.nhtsa_http", f"HTTP {resp.status}")
                        continue
                    payload = await resp.json(content_type=None)
                rows = pcc.parse_nhtsa_recalls(payload, do_not_drive=switches.set_on(switches.RECALLS_DO_NOT_DRIVE))
                if rows:
                    await db.execute_many(
                        _UPSERT_RECALL,
                        [
                            (
                                r["recall_id"], r["source"], r["ticker"], r["company_name"],
                                r["category"], r["hazard_summary"], r["affected_units"],
                                r["recall_date"], r["severity"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            except Exception as exc:
                swallowed("collector_filings.nhtsa", exc, logger)
            await asyncio.sleep(0.4)

    for kind in ("device", "drug", "food"):
        try:
            async with session.get(
                OPENFDA_ENFORCEMENT_URL.format(kind=kind),
                params={"sort": "report_date:desc", "limit": "100"},
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_filings.openfda_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            rows = pcc.parse_openfda_recalls(payload, category=kind)
            if rows:
                await db.execute_many(
                    _UPSERT_RECALL,
                    [
                        (
                            r["recall_id"], r["source"], r["ticker"], r["company_name"],
                            r["category"], r["hazard_summary"], r["affected_units"],
                            r["recall_date"], r["severity"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_filings.openfda", exc, logger)
        await asyncio.sleep(0.6)

    return stored


async def poll_workforce_signals(db: Any, session: aiohttp.ClientSession) -> int:
    """Ingest configured public DOL H-1B LCA and state WARN Act CSV feeds when URLs are supplied."""
    timeout = aiohttp.ClientTimeout(total=45)
    stored = 0

    h1b_url = os.getenv("DOL_H1B_LCA_CSV_URL", "").strip()
    if h1b_url:
        try:
            async with session.get(h1b_url, timeout=timeout) as resp:
                if resp.status == 200:
                    text = await resp.text()
                    rows = await asyncio.to_thread(pcc.parse_h1b_lca_csv, text)
                    if rows:
                        await db.execute_many(
                            _UPSERT_WORKFORCE,
                            [
                                (
                                    r["record_id"], r["source"], r["ticker"], r["company_name"],
                                    r["state"], r["city"], r["headcount"], r["wage_median_usd"],
                                    r["effective_date"], r["kind"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
                else:
                    _record_drop("collector_filings.h1b_lca_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_filings.h1b_lca", exc, logger)
    else:
        _record_drop("collector_filings.h1b_url_unset", "DOL_H1B_LCA_CSV_URL unset")

    warn_urls_raw = os.getenv("STATE_WARN_CSV_URLS", "").strip()
    if warn_urls_raw:
        for entry in warn_urls_raw.split(","):
            entry = entry.strip()
            if "=" not in entry:
                continue
            st, url = entry.split("=", 1)
            try:
                async with session.get(url.strip(), timeout=timeout) as resp:
                    if resp.status == 200:
                        text = await resp.text()
                        rows = await asyncio.to_thread(pcc.parse_warn_notices_csv, text, state=st.strip().upper())
                        if rows:
                            await db.execute_many(
                                _UPSERT_WORKFORCE,
                                [
                                    (
                                        r["record_id"], r["source"], r["ticker"], r["company_name"],
                                        r["state"], r["city"], r["headcount"], r["wage_median_usd"],
                                        r["effective_date"], r["kind"],
                                    )
                                    for r in rows
                                ],
                            )
                            stored += len(rows)
                    else:
                        _record_drop("collector_filings.warn_csv_http", f"HTTP {resp.status}")
            except Exception as exc:
                swallowed("collector_filings.warn_csv", exc, logger)
    else:
        _record_drop("collector_filings.warn_url_unset", "STATE_WARN_CSV_URLS unset")

    return stored


async def poll_innovation_filings(db: Any, session: aiohttp.ClientSession) -> int:
    """Fetch USPTO PatentsView grants (optional PATENTSVIEW_API_KEY) and optional FCC JSON mirror."""
    timeout = aiohttp.ClientTimeout(total=30)
    stored = 0

    pv_key = os.getenv("PATENTSVIEW_API_KEY", "").strip()
    if pv_key:
        since = (datetime.now(timezone.utc) - timedelta(days=90)).strftime("%Y-%m-%d")
        headers = {"X-Api-Key": pv_key}
        for org in TRACKED_PATENT_ORGS:
            try:
                body = {
                    "q": {"_and": [{"_gte": {"patent_date": since}}, {"_contains": {"assignees.assignee_organization": org}}]},
                    "f": ["patent_id", "patent_title", "patent_date", "assignees.assignee_organization", "cpc_current.cpc_group_id"],
                    "o": {"size": 25},
                }
                async with session.post(PATENTSVIEW_URL, json=body, headers=headers, timeout=timeout) as resp:
                    if resp.status != 200:
                        _record_drop("collector_filings.patentsview_http", f"HTTP {resp.status}")
                        continue
                    payload = await resp.json(content_type=None)
                rows = pcc.parse_patentsview_grants(payload)
                if rows:
                    await db.execute_many(
                        _UPSERT_INNOVATION,
                        [
                            (
                                r["filing_id"], r["source"], r["ticker"], r["assignee"],
                                r["title"], r["category"], r["filed_date"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            except Exception as exc:
                swallowed("collector_filings.patentsview", exc, logger)
            await asyncio.sleep(0.8)
    else:
        _record_drop("collector_filings.patentsview_missing_key", "PATENTSVIEW_API_KEY unset")

    fcc_url = os.getenv("FCC_GRANTS_JSON_URL", "").strip()
    if fcc_url:
        try:
            async with session.get(fcc_url, timeout=timeout) as resp:
                if resp.status == 200:
                    payload = await resp.json(content_type=None)
                    rows = pcc.parse_fcc_filings(payload)
                    if rows:
                        await db.execute_many(
                            _UPSERT_INNOVATION,
                            [
                                (
                                    r["filing_id"], r["source"], r["ticker"], r["assignee"],
                                    r["title"], r["category"], r["filed_date"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
                else:
                    _record_drop("collector_filings.fcc_id_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_filings.fcc_id", exc, logger)

    return stored


async def run_forever(
    sec_headers: Dict[str, str],
    cik_ticker_fn: Callable[[], Dict[str, str]],
    redis_client: Any = None,
) -> None:
    """Periodic loop for consumer, executive-pay, safety, workforce, and innovation datasets."""
    failures = 0
    raw_redis = getattr(redis_client, "raw", redis_client) if redis_client else None
    while True:
        try:
            db = await get_timescale()
            connector = aiohttp.TCPConnector(limit=10, force_close=True)
            async with aiohttp.ClientSession(headers={"User-Agent": USER_AGENT}, connector=connector) as session:
                total = 0
                total += await poll_cfpb_complaints(db, session, raw_redis=raw_redis)
                total += await poll_safety_recalls(db, session)
                total += await poll_exec_comp_xbrl(db, session, sec_headers, cik_ticker_fn(), raw_redis=raw_redis)
                total += await poll_workforce_signals(db, session)
                total += await poll_innovation_filings(db, session)
            if total:
                _collector_metrics("collector-filings").ingested(count=total, source="public_corp_expansion")
            logger.info("Public corporate expansion pass complete: %s records upserted.", total)
            failures = 0
        except Exception as exc:
            failures += 1
            swallowed("collector_filings.public_expansion", exc, logger)
        await asyncio.sleep(next_delay(failures, PASS_INTERVAL_SEC))
