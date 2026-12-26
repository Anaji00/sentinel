"""
services/collector-civic/public_expansion.py

Async public accountability passes for `collector-civic`:
  - congress_trades_pass: House Clerk STOCK Act PTR XML index (plus optional Senate JSON feed)
  - fec_pac_pass: OpenFEC corporate PAC disbursements to federal candidates
  - fara_pass: DOJ FARA bulk Foreign Principals ZIP/CSV
  - municipal_surveillance_pass: Socrata Open Checkbooks (NYC/Chicago/Austin/Seattle/SF) + MuckRock FOIA
  - epa_osha_pass: EPA ECHO significant non-compliance facilities + optional OSHA enforcement feed
  - irs_990_pass: ProPublica Nonprofit Explorer corporate & police foundations

All free public endpoints; optional API keys degrade cleanly without crashing.
"""
from __future__ import annotations

import asyncio
import io
import logging
import os
import re
import zipfile
from collections import Counter
from datetime import date, datetime, timezone
from typing import Any, List, Optional, Set, Tuple

import aiohttp

from shared.utils import congress_committees as cc
from shared.utils import house_ptr
from shared.utils import public_accountability as pa
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.xlsx_lite import read_member

logger = logging.getLogger("collector.civic.public_expansion")


def _record_drop(site: str, reason: str) -> None:
    dropped(site, reason, logger)
    _collector_metrics("collector-civic").rejected(site)

CONGRESS_PASS_SEC = 12 * 3600
FEC_PASS_SEC = 24 * 3600
FARA_PASS_SEC = 7 * 24 * 3600
MUNI_SURV_PASS_SEC = 24 * 3600
EPA_OSHA_PASS_SEC = 48 * 3600
IRS_990_PASS_SEC = 7 * 24 * 3600

HOUSE_FD_ZIP_URL = "https://disclosures-clerk.house.gov/public_disc/financial-pdfs/{year}FD.zip"
FARA_PRINCIPALS_ZIP_URL = "https://efile.fara.gov/bulk/zip/FARA_All_ForeignPrincipals.csv.zip"
OPENFEC_DISBURSEMENTS_URL = "https://api.open.fec.gov/v1/schedules/schedule_b/"
MUCKROCK_FOIA_URL = "https://www.muckrock.com/api_v1/foia/"
EPA_ECHO_URL = "https://echodata.epa.gov/echo/echo_rest_services.get_facilities"
EPA_ECHO_ROWS_URL = "https://echodata.epa.gov/echo/echo_rest_services.get_qid"
PROPUBLICA_990_SEARCH_URL = "https://projects.propublica.org/nonprofits/api/v2/search.json"

# Public Socrata Open Checkbook / city contract endpoints (keyless JSON, bounded $limit).
# Austin and Seattle were removed on 24 Dec 2026: the first id is a traffic-signal data set, the second no longer answers.
SOCRATA_CITY_SOURCES: Tuple[Tuple[str, str, str], ...] = (
    ("Chicago", "IL", "https://data.cityofchicago.org/resource/rsxa-ify5.json"),
    ("San Francisco", "CA", "https://data.sf.gov/resource/cqi5-hm2d.json"),
)

PTR_PDFS_PER_YEAR = 40
_READ_PTRS: Set[str] = set()                    # filings read since the start, scanned ones without text included
# A filing that cannot be read is left alone after this many tries, so it stops taking a place from the others. Tried again after a restart.
PTR_MAX_TRIES = 3
_PTR_FAILURES: Counter[str] = Counter()

# Corporate PAC committee IDs (OpenFEC) -> listed ticker, and what the committee's name must hold. The name is checked on every answer: until
# 26 Dec 2026 a party committee's payments were stored as UnitedHealth's, and the ids of Motorola and Palantir belonged to neither.
TRACKED_CORP_PACS: Tuple[Tuple[str, str, str], ...] = (
    ("C00303024", "LMT", r"lockheed"),
    ("C00097568", "RTX", r"raytheon|rtx"),
    ("C00088591", "NOC", r"northrop"),
    ("C00078451", "GD", r"general dynamics"),
    ("C00142711", "BA", r"boeing"),
    ("C00121368", "XOM", r"exxon"),
    ("C00035006", "CVX", r"chevron"),
    ("C00428623", "GOOGL", r"google|alphabet"),
    ("C00502906", "META", r"meta|facebook"),
    ("C00360354", "AMZN", r"amazon"),
    ("C00227546", "MSFT", r"microsoft"),
    ("C00104299", "JPM", r"j\.?p\.? ?morgan"),
    ("C00274431", "UNH", r"united ?health"),
    ("C00016683", "PFE", r"pfizer"),
    ("C00093054", "WMT", r"wal-?mart"),
    ("C00075341", "MSI", r"motorola"),
    ("C00498691", "PLTR", r"palantir"),
)

# Search words, the ticker, and what an organisation's name must hold to be that company's: the search also returns names that only resemble it.
TRACKED_990_QUERIES: Tuple[Tuple[str, Optional[str], str], ...] = (
    ("Police Foundation", None, ""),
    ("Axon Foundation", "AXON", r"axon"),
    ("Palantir Foundation", "PLTR", r"palantir"),
    ("Walmart Foundation", "WMT", r"wal-?mart"),
    ("JPMorgan Chase Foundation", "JPM", r"j\.?p\.? ?morgan"),
    ("ExxonMobil Foundation", "XOM", r"exxon"),
    ("Bank of America Charitable Foundation", "BAC", r"bank of america"),
    ("Motorola Solutions Foundation", "MSI", r"motorola"),
)

_UPSERT_CONGRESS = """
    INSERT INTO congress_trades (
        doc_id, member, chamber, party, state, ticker, asset_description,
        side, amount_range, traded_date, filed_date, committee_conflict, source_url, asset_type, filing_status
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
    ON CONFLICT (doc_id) DO UPDATE SET
        ticker = COALESCE(EXCLUDED.ticker, congress_trades.ticker),
        side = CASE WHEN EXCLUDED.side <> 'disclosure' THEN EXCLUDED.side ELSE congress_trades.side END,
        amount_range = COALESCE(EXCLUDED.amount_range, congress_trades.amount_range),
        committee_conflict = COALESCE(EXCLUDED.committee_conflict, congress_trades.committee_conflict),
        source_url = COALESCE(EXCLUDED.source_url, congress_trades.source_url),
        asset_type = COALESCE(EXCLUDED.asset_type, congress_trades.asset_type),
        filing_status = COALESCE(EXCLUDED.filing_status, congress_trades.filing_status),
        asset_description = CASE WHEN EXCLUDED.asset_type IS NOT NULL THEN EXCLUDED.asset_description ELSE congress_trades.asset_description END,
        traded_date = CASE WHEN EXCLUDED.asset_type IS NOT NULL THEN EXCLUDED.traded_date ELSE congress_trades.traded_date END,
        ingested_at = NOW()
"""

_UPSERT_FEC = """
    INSERT INTO fec_pac_contributions (
        sub_id, committee_id, committee_name, ticker, recipient_name,
        recipient_party, recipient_office, amount_usd, contribution_date, cycle
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (sub_id) DO UPDATE SET
        amount_usd = EXCLUDED.amount_usd,
        ticker = COALESCE(EXCLUDED.ticker, fec_pac_contributions.ticker),
        ingested_at = NOW()
"""

_UPSERT_FARA = """
    INSERT INTO fara_foreign_agents (
        reg_num, registrant_name, foreign_principal, country,
        reg_date, terminated_date, activity_summary
    ) VALUES ($1,$2,$3,$4,$5,$6,$7)
    ON CONFLICT (reg_num, foreign_principal) DO UPDATE SET
        registrant_name = EXCLUDED.registrant_name,
        terminated_date = EXCLUDED.terminated_date,
        activity_summary = COALESCE(EXCLUDED.activity_summary, fara_foreign_agents.activity_summary),
        ingested_at = NOW()
"""

_UPSERT_MUNI = """
    INSERT INTO municipal_surveillance_contracts (
        record_id, source, city, state, agency, vendor, ticker,
        amount_usd, award_date, description, url
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
    ON CONFLICT (record_id) DO UPDATE SET
        amount_usd = COALESCE(EXCLUDED.amount_usd, municipal_surveillance_contracts.amount_usd),
        ticker = COALESCE(EXCLUDED.ticker, municipal_surveillance_contracts.ticker),
        description = COALESCE(EXCLUDED.description, municipal_surveillance_contracts.description),
        ingested_at = NOW()
"""

_UPSERT_ENV = """
    INSERT INTO environmental_safety_violations (
        case_id, source, ticker, company_name, facility_name, state,
        lat, lon, penalty_usd, violation_date, summary
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
    ON CONFLICT (case_id) DO UPDATE SET
        penalty_usd = COALESCE(EXCLUDED.penalty_usd, environmental_safety_violations.penalty_usd),
        violation_date = COALESCE(EXCLUDED.violation_date, environmental_safety_violations.violation_date),
        summary = EXCLUDED.summary,
        ingested_at = NOW()
"""

_UPSERT_990 = """
    INSERT INTO nonprofit_990_links (
        ein, org_name, ntee_code, linked_ticker, tax_year,
        revenue_usd, assets_usd, grants_usd, city, state
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
    ON CONFLICT (ein) DO UPDATE SET
        tax_year = COALESCE(EXCLUDED.tax_year, nonprofit_990_links.tax_year),
        revenue_usd = COALESCE(EXCLUDED.revenue_usd, nonprofit_990_links.revenue_usd),
        assets_usd = COALESCE(EXCLUDED.assets_usd, nonprofit_990_links.assets_usd),
        grants_usd = COALESCE(EXCLUDED.grants_usd, nonprofit_990_links.grants_usd),
        linked_ticker = EXCLUDED.linked_ticker,
        ingested_at = NOW()
"""


# Rows stored under a committee this list does not hold, and contracts numbered by their place in an answer, which named another contract each time.
_UNTRACKED_PACS_SQL = "UPDATE fec_pac_contributions SET ticker = NULL WHERE ticker IS NOT NULL AND NOT (committee_id = ANY($1::text[]))"
_UNNUMBERED_CONTRACTS_SQL = "UPDATE municipal_surveillance_contracts SET ticker = NULL WHERE ticker IS NOT NULL AND record_id LIKE $1"


def _named(pattern: str, name: Any) -> bool:
    return re.search(rf"\b(?:{pattern})", str(name or ""), re.IGNORECASE) is not None


def _extract_first_zip_member(raw_bytes: bytes, suffix: str) -> str:
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as zf:
        candidates = [n for n in zf.namelist() if n.lower().endswith(suffix.lower())]
        if not candidates:
            return ""
        return read_member(zf, candidates[0]).decode("utf-8", errors="replace")


def _ptr_failed(doc_id: str) -> None:
    _PTR_FAILURES[doc_id] += 1
    if _PTR_FAILURES[doc_id] == PTR_MAX_TRIES:
        _record_drop("collector_civic.congress_ptr_parked", doc_id)


async def congress_trades_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch House Clerk PTR disclosure XML index (current + prior year) and optional Senate feed."""
    year = datetime.now(timezone.utc).year
    stored = 0
    api_calls = 0
    timeout = aiohttp.ClientTimeout(total=45)

    for yr in (year, year - 1):
        url = HOUSE_FD_ZIP_URL.format(year=yr)
        api_calls += 1
        try:
            async with session.get(url, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_civic.congress_house_http", f"{yr}:HTTP {resp.status}")
                    continue
                blob = await resp.read()
            xml_text = await asyncio.to_thread(_extract_first_zip_member, blob, ".xml")
            rows = await asyncio.to_thread(pa.parse_house_fd_xml, xml_text, year=yr)
            if rows:
                params = [
                    (
                        r["doc_id"], r["member"], r["chamber"], r["party"], r["state"],
                        r["ticker"], r["asset_description"], r["side"], r["amount_range"],
                        r["traded_date"], r["filed_date"], r["committee_conflict"], r["source_url"], None, None,
                    )
                    for r in rows
                ]
                await db.execute_many(_UPSERT_CONGRESS, params)
                stored += len(params)
                # Parse the newest House PTR PDFs not read yet into ticker-level trades (bounded).
                unread = [r for r in rows if r["doc_id"] not in _READ_PTRS and _PTR_FAILURES[r["doc_id"]] < PTR_MAX_TRIES]
                for r in sorted(unread, key=lambda x: x["filed_date"], reverse=True)[:PTR_PDFS_PER_YEAR]:
                    pdf_url = r.get("source_url")
                    if not pdf_url:
                        continue
                    try:
                        api_calls += 1
                        async with session.get(pdf_url, timeout=aiohttp.ClientTimeout(total=20)) as presp:
                            if presp.status != 200:
                                _record_drop("collector_civic.congress_ptr_pdf_http", f"HTTP {presp.status}")
                                _ptr_failed(r["doc_id"])
                                continue
                            pdf_bytes = await presp.read()
                        pdf_text = await asyncio.to_thread(house_ptr.pdf_text, pdf_bytes)
                        txs = await asyncio.to_thread(
                            pa.parse_house_ptr_pdf_text,
                            pdf_text,
                            doc_id=r["doc_id"],
                            member=r["member"],
                            state=r["state"],
                            filed_date=r["filed_date"],
                            source_url=pdf_url,
                        )
                        if txs:
                            await db.execute_many(
                                _UPSERT_CONGRESS,
                                [
                                    (
                                        t["doc_id"], t["member"], t["chamber"], t["party"], t["state"],
                                        t["ticker"], t["asset_description"], t["side"], t["amount_range"],
                                        t["traded_date"], t["filed_date"], t["committee_conflict"], t["source_url"], t["asset_type"],
                                        t["filing_status"],
                                    )
                                    for t in txs
                                ],
                            )
                            stored += len(txs)
                        else:
                            # A scan has no text; the other filings hold only assets without a ticker, or a layout this cannot read.
                            _record_drop("collector_civic.congress_ptr_no_trades" if pdf_text.strip() else "collector_civic.congress_ptr_scanned", r["doc_id"])
                        _READ_PTRS.add(r["doc_id"])
                    except Exception as pexc:
                        swallowed("collector_civic.congress_ptr_pdf", pexc, logger)
                        _ptr_failed(r["doc_id"])
                    await asyncio.sleep(0.3)
        except Exception as exc:
            swallowed("collector_civic.congress_house", exc, logger)
        await asyncio.sleep(1.0)

    # Optional structured Senate/House JSON mirror URL configured by operator.
    extra_url = os.getenv("CONGRESS_TRADES_JSON_URL", "").strip()
    if extra_url:
        api_calls += 1
        try:
            async with session.get(extra_url, timeout=timeout) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    raw_rows = data if isinstance(data, list) else (data.get("results") or [])
                    parsed = await asyncio.to_thread(pa.parse_senate_ptr_rows, raw_rows)
                    if parsed:
                        params = [
                            (
                                r["doc_id"], r["member"], r["chamber"], r["party"], r["state"],
                                r["ticker"], r["asset_description"], r["side"], r["amount_range"],
                                r["traded_date"], r["filed_date"], r["committee_conflict"], r["source_url"], None, None,
                            )
                            for r in parsed
                        ]
                        await db.execute_many(_UPSERT_CONGRESS, params)
                        stored += len(params)
                else:
                    _record_drop("collector_civic.congress_extra_json_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_civic.congress_extra_json", exc, logger)

    try:
        api_calls += await label_committee_conflicts(db, session)
    except Exception as exc:
        swallowed("collector_civic.congress_committees", exc, logger)
    return (stored, api_calls)


async def label_committee_conflicts(db: Any, session: aiohttp.ClientSession) -> int:
    """Set each trade's committee overlap from the current committee rosters; returns the requests made.

    Only trades filed in the current Congress, whose rosters these are. A stored label the rosters do not support is cleared, which removes
    the ones guessed from a surname before 24 Dec 2026. An unread roster changes nothing."""
    files: List[Any] = []
    for name in cc.FILES:
        async with session.get(cc.BASE_URL + name, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status != 200:
                _record_drop("collector_civic.congress_committees_http", f"{name}: HTTP {resp.status}")
                return len(files) + 1
            files.append(await resp.json(content_type=None))
    roster = await asyncio.to_thread(cc.build_roster, *files)
    if not any(m.committees for m in roster):       # early in a new Congress the rosters are empty
        return len(files)
    year = datetime.now(timezone.utc).year
    trades = await db.query("SELECT doc_id, member, chamber, state, ticker, committee_conflict FROM congress_trades "
                            "WHERE ticker IS NOT NULL AND filed_date >= $1", date(year - 1 + year % 2, 1, 3))
    changes = []
    for t in trades or []:
        label = pa.tag_committee_conflict(cc.committees_of(roster, t["member"], t["state"], t["chamber"]), t["ticker"])
        label = label[:120] if label else None
        if label != t["committee_conflict"]:
            changes.append((t["doc_id"], label))
    if changes:
        await db.execute_many("UPDATE congress_trades SET committee_conflict = $2 WHERE doc_id = $1", changes)
    return len(files)


async def fec_pac_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch corporate PAC disbursements to federal candidates via OpenFEC API."""
    api_key = os.getenv("FEC_API_KEY", "").strip() or "DEMO_KEY"
    cycle = datetime.now(timezone.utc).year
    cycle = cycle if cycle % 2 == 0 else cycle + 1
    stored = 0
    api_calls = 0
    timeout = aiohttp.ClientTimeout(total=30)
    # Cap DEMO_KEY calls to avoid rate-limit exhaustion.
    pacs = TRACKED_CORP_PACS[:6] if api_key == "DEMO_KEY" else TRACKED_CORP_PACS

    try:
        await db.execute_many(_UNTRACKED_PACS_SQL, [([pac[0] for pac in TRACKED_CORP_PACS],)])
    except Exception as exc:
        swallowed("collector_civic.fec_untracked", exc, logger)
    for committee_id, ticker, name in pacs:
        api_calls += 1
        try:
            params = {
                "committee_id": committee_id,
                "two_year_transaction_period": str(cycle),
                "sort": "-disbursement_date",
                "per_page": "50",
                "api_key": api_key,
            }
            async with session.get(OPENFEC_DISBURSEMENTS_URL, params=params, timeout=timeout) as resp:
                if resp.status == 429:
                    _record_drop("collector_civic.fec_rate_limit", "HTTP 429")
                    break
                if resp.status != 200:
                    _record_drop("collector_civic.fec_http", f"{committee_id}:HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            rows = pa.parse_fec_contributions(payload, ticker=ticker)
            if any(not _named(name, r["committee_name"]) for r in rows):
                _record_drop("collector_civic.fec_wrong_committee", f"{committee_id} is not {ticker}")
                continue
            if rows:
                await db.execute_many(
                    _UPSERT_FEC,
                    [
                        (
                            r["sub_id"], r["committee_id"], r["committee_name"], r["ticker"],
                            r["recipient_name"], r["recipient_party"], r["recipient_office"],
                            r["amount_usd"], r["contribution_date"], r["cycle"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.fec_pac", exc, logger)
        await asyncio.sleep(1.5 if api_key == "DEMO_KEY" else 0.5)

    return (stored, api_calls)


async def fara_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch DOJ FARA bulk Foreign Principals CSV ZIP (keyless)."""
    timeout = aiohttp.ClientTimeout(total=60)
    try:
        async with session.get(FARA_PRINCIPALS_ZIP_URL, timeout=timeout) as resp:
            if resp.status != 200:
                _record_drop("collector_civic.fara_http", f"HTTP {resp.status}")
                return (0, 1)
            blob = await resp.read()
        csv_text = await asyncio.to_thread(_extract_first_zip_member, blob, ".csv")
        rows = await asyncio.to_thread(pa.parse_fara_principals, csv_text)
        if not rows:
            return (0, 1)
        # Keep active registrations and most recent 5,000 entries to stay memory-bounded.
        active_or_recent = sorted(
            rows,
            key=lambda r: (r["terminated_date"] is None, r["reg_date"] or datetime(1970, 1, 1).date()),
            reverse=True,
        )[:5000]
        await db.execute_many(
            _UPSERT_FARA,
            [
                (
                    r["reg_num"], r["registrant_name"], r["foreign_principal"],
                    r["country"], r["reg_date"], r["terminated_date"], r["activity_summary"],
                )
                for r in active_or_recent
            ],
        )
        return (len(active_or_recent), 1)
    except Exception as exc:
        swallowed("collector_civic.fara", exc, logger)
        return (0, 1)


async def municipal_surveillance_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch city surveillance/police-tech contracts from Socrata Checkbooks + MuckRock FOIA."""
    stored = 0
    api_calls = 0
    timeout = aiohttp.ClientTimeout(total=30)

    for city, state, base_url in SOCRATA_CITY_SOURCES:
        try:
            await db.execute_many(_UNNUMBERED_CONTRACTS_SQL, [(f"{city.lower()}:{city.lower()}:%",)])
        except Exception as exc:
            swallowed("collector_civic.socrata_unnumbered", exc, logger)
        for query in ("Axon", "Flock", "Motorola", "ShotSpotter"):
            api_calls += 1
            try:
                async with session.get(base_url, params={"$q": query, "$limit": "100"}, timeout=timeout) as resp:
                    if resp.status != 200:
                        _record_drop("collector_civic.socrata_http", f"HTTP {resp.status}")
                        continue
                    data = await resp.json(content_type=None)
                if not isinstance(data, list):
                    continue
                rows = pa.parse_socrata_contracts(data, city=city, state=state, surveillance_only=True)
                if rows:
                    await db.execute_many(
                        _UPSERT_MUNI,
                        [
                            (
                                r["record_id"], r["source"], r["city"], r["state"], r["agency"],
                                r["vendor"], r["ticker"], r["amount_usd"], r["award_date"],
                                r["description"], r["url"],
                            )
                            for r in rows
                        ],
                    )
                    stored += len(rows)
            except Exception as exc:
                swallowed("collector_civic.socrata", exc, logger)
            await asyncio.sleep(0.5)

    for term in ("Flock Safety", "Axon body camera", "ShotSpotter", "Cellebrite"):
        api_calls += 1
        try:
            async with session.get(
                MUCKROCK_FOIA_URL,
                params={"search": term, "status": "done", "page_size": "25"},
                timeout=timeout,
            ) as resp:
                if resp.status != 200:
                    _record_drop("collector_civic.muckrock_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            rows = pa.parse_muckrock_foia(payload)
            if rows:
                await db.execute_many(
                    _UPSERT_MUNI,
                    [
                        (
                            r["record_id"], r["source"], r["city"], r["state"], r["agency"],
                            r["vendor"], r["ticker"], r["amount_usd"], r["award_date"],
                            r["description"], r["url"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.muckrock", exc, logger)
        await asyncio.sleep(1.0)

    return (stored, api_calls)


async def epa_osha_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch EPA ECHO significant non-compliance facilities & optional OSHA feed."""
    stored = 0
    api_calls = 0
    timeout = aiohttp.ClientTimeout(total=35)

    for company in ("EXXON", "CHEVRON", "DOW", "TYSON", "BOEING", "TESLA", "INTEL", "3M", "VALERO", "MARATHON"):
        api_calls += 1
        try:
            params = {
                "output": "JSON",
                "p_fn": company,
                "p_qiv": "GT0",
                "responseset": "30",
            }
            async with session.get(EPA_ECHO_URL, params=params, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_civic.epa_echo_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            # The search answers with totals and a query number; the facilities come from a second call with that number.
            qid = str(((payload or {}).get("Results") or {}).get("QueryID") or "")
            if qid:
                api_calls += 1
                async with session.get(EPA_ECHO_ROWS_URL, params={"output": "JSON", "qid": qid, "pageno": "1"}, timeout=timeout) as resp:
                    if resp.status != 200:
                        _record_drop("collector_civic.epa_echo_rows_http", f"HTTP {resp.status}")
                        continue
                    payload = await resp.json(content_type=None)
            rows = pa.parse_epa_echo(payload)
            if rows:
                await db.execute_many(
                    _UPSERT_ENV,
                    [
                        (
                            r["case_id"], r["source"], r["ticker"], r["company_name"],
                            r["facility_name"], r["state"], r["lat"], r["lon"],
                            r["penalty_usd"], r["violation_date"], r["summary"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.epa_echo", exc, logger)
        await asyncio.sleep(0.8)

    osha_url = os.getenv("OSHA_INSPECTIONS_JSON_URL", "").strip()
    if osha_url:
        api_calls += 1
        try:
            headers = {}
            osha_key = os.getenv("OSHA_API_KEY", "").strip()
            if osha_key:
                headers["X-API-KEY"] = osha_key
            async with session.get(osha_url, headers=headers, timeout=timeout) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    raw_rows = data if isinstance(data, list) else (data.get("results") or [])
                    rows = pa.parse_osha_inspections(raw_rows)
                    if rows:
                        await db.execute_many(
                            _UPSERT_ENV,
                            [
                                (
                                    r["case_id"], r["source"], r["ticker"], r["company_name"],
                                    r["facility_name"], r["state"], r["lat"], r["lon"],
                                    r["penalty_usd"], r["violation_date"], r["summary"],
                                )
                                for r in rows
                            ],
                        )
                        stored += len(rows)
                else:
                    _record_drop("collector_civic.osha_http", f"HTTP {resp.status}")
        except Exception as exc:
            swallowed("collector_civic.osha", exc, logger)

    return (stored, api_calls)


async def irs_990_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    """Fetch IRS Form 990 nonprofit & foundation records via ProPublica Nonprofit Explorer."""
    stored = 0
    api_calls = 0
    timeout = aiohttp.ClientTimeout(total=30)

    for query, ticker, name in TRACKED_990_QUERIES:
        api_calls += 1
        try:
            async with session.get(PROPUBLICA_990_SEARCH_URL, params={"q": query}, timeout=timeout) as resp:
                if resp.status != 200:
                    _record_drop("collector_civic.irs_990_http", f"HTTP {resp.status}")
                    continue
                payload = await resp.json(content_type=None)
            rows = pa.parse_irs_990_orgs(payload)[:15]
            for r in rows:
                r["linked_ticker"] = ticker if ticker and _named(name, r["org_name"]) else r["linked_ticker"]
            if rows:
                await db.execute_many(
                    _UPSERT_990,
                    [
                        (
                            r["ein"], r["org_name"], r["ntee_code"], r["linked_ticker"],
                            r["tax_year"], r["revenue_usd"], r["assets_usd"],
                            r["grants_usd"], r["city"], r["state"],
                        )
                        for r in rows
                    ],
                )
                stored += len(rows)
        except Exception as exc:
            swallowed("collector_civic.irs_990", exc, logger)
        await asyncio.sleep(0.8)

    return (stored, api_calls)
