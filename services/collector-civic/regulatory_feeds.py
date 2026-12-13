"""
services/collector-civic/regulatory_feeds.py

Two record-only passes (I/O shell over shared/utils/{sec_enforcement,easa_czib}.py; terms are in those docstrings):

  - sec_enforcement_pass: the SEC's litigation-release, administrative-proceeding and trading-suspension feeds into
    `sec_enforcement_actions`. A respondent that is exactly a listed issuer's name is a candidate; it is credited to the ticker
    only when the release page agrees (litigation releases only). At most MAX_PAGE_FETCHES release pages a pass.
  - easa_czib_pass: EASA conflict-zone bulletins into `easa_czibs`, tagged with the conflict zones they name.

Nothing is published, scored or alerted; a pass writes rows and returns (rows stored, items rejected or left uncredited).
"""
from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from shared.utils import easa_czib as ez
from shared.utils import sec_enforcement as se
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.civic.regulatory_feeds")

SEC_ENFORCEMENT_PASS_SEC = 3600
EASA_CZIB_PASS_SEC = 6 * 3600
MAX_PAGE_FETCHES = 10
MAX_PAGE_ATTEMPTS = 3
_page_failures: Dict[str, int] = {}           # release pages that would not load; parked at MAX_PAGE_ATTEMPTS until a restart
EASA_AGENT = "Sentinel-Intelligence-Platform/1.0 (conflict-zone research)"      # EASA, not the SEC: no contact address is required
_TIMEOUT = aiohttp.ClientTimeout(total=45)

_SEC_UPSERT_SQL = """
    INSERT INTO sec_enforcement_actions (
        doc_id, kind, title, link, published, parties, candidate_ticker, credited_ticker, corroboration, page_checked
    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
    ON CONFLICT (doc_id) DO UPDATE SET title = EXCLUDED.title, link = EXCLUDED.link, published = EXCLUDED.published,
        parties = EXCLUDED.parties, candidate_ticker = EXCLUDED.candidate_ticker,
        credited_ticker = EXCLUDED.credited_ticker, corroboration = EXCLUDED.corroboration, page_checked = EXCLUDED.page_checked
"""

_CZIB_UPSERT_SQL = """
    INSERT INTO easa_czibs (nid, czib_id, revision, title, link, status, country, issued, valid_until, published, zone_ids, source)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
    ON CONFLICT (nid) DO UPDATE SET czib_id = COALESCE(EXCLUDED.czib_id, easa_czibs.czib_id),
        revision = GREATEST(EXCLUDED.revision, easa_czibs.revision), title = EXCLUDED.title,
        link = COALESCE(EXCLUDED.link, easa_czibs.link), status = EXCLUDED.status, country = EXCLUDED.country,
        issued = EXCLUDED.issued, valid_until = EXCLUDED.valid_until,
        published = COALESCE(EXCLUDED.published, easa_czibs.published), zone_ids = EXCLUDED.zone_ids, updated_at = NOW()
"""


async def _get_text(session: aiohttp.ClientSession, url: str, headers: Dict[str, str], *, sec: bool) -> str:
    if sec:
        await sec_slot()
    async with session.get(url, headers=headers, timeout=_TIMEOUT) as resp:
        resp.raise_for_status()
        return await resp.text()


async def sec_enforcement_pass(db: Any, session: aiohttp.ClientSession, *, resolver: Optional[Any] = None) -> Tuple[int, int]:
    agent = os.getenv("SEC_USER_AGENT", "").strip()
    if not agent:
        dropped("collector.civic.sec_enforcement", "SEC_USER_AGENT is not set", logger)
        _collector_metrics("collector-civic").rejected("no_sec_user_agent")
        return 0, 0
    if resolver is None:
        from corporate_osint import load_resolver_from_db
        resolver = await load_resolver_from_db(db, session)
    headers = {"User-Agent": agent}
    items: List[se.EnforcementItem] = []
    for kind, url in se.FEEDS.items():
        try:
            got, rejected = se.parse_feed(await _get_text(session, url, headers, sec=True), kind)  # type: ignore[arg-type]
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed(f"collector.civic.sec_enforcement.{kind}", e, logger)
            continue
        if rejected:
            dropped("collector.civic.sec_enforcement", f"{rejected} {kind} items failed validation", logger)
        items.extend(got)
    if not items:
        return 0, 0
    # A litigation release with a candidate whose page was never read is not finished: it is tried again.
    known = {r["doc_id"] for r in (await db.query(
        "SELECT doc_id FROM sec_enforcement_actions WHERE doc_id = ANY($1::text[]) "
        "AND (page_checked OR candidate_ticker IS NULL OR kind <> 'litigation_release')", [i.doc_id for i in items]) or [])}
    items = [i for i in items if i.doc_id]
    rows: List[Tuple[Any, ...]] = []
    uncredited = fetched = 0
    for item in items:
        if item.doc_id in known or _page_failures.get(item.doc_id, 0) >= MAX_PAGE_ATTEMPTS:
            continue
        cand = se.candidate(item.parties, resolver)
        checked = False
        credited = None
        if cand and item.kind == "litigation_release" and fetched < MAX_PAGE_FETCHES:
            fetched += 1
            try:
                text = se.page_text(await _get_text(session, item.link, headers, sec=True))
                checked = True
                credited = se.credit(cand, text)
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                _page_failures[item.doc_id] = _page_failures.get(item.doc_id, 0) + 1
                swallowed("collector.civic.sec_enforcement.page", e, logger, detail=item.doc_id)
        if cand and not (credited and credited.corroboration):
            uncredited += 1
        rows.append((
            item.doc_id, item.kind, item.title, item.link, item.published, item.parties,
            cand.ticker if cand else None,
            credited.ticker if credited and credited.corroboration else None,
            credited.corroboration if credited else None, checked,
        ))
    if rows:
        await db.execute_many(_SEC_UPSERT_SQL, rows)
    return len(rows), uncredited


async def easa_czib_pass(db: Any, session: aiohttp.ClientSession) -> Tuple[int, int]:
    headers = {"User-Agent": EASA_AGENT}
    feed: List[ez.FeedItem] = []
    records: List[ez.ExportRecord] = []
    rejected = 0
    for name, url, parse in (("feed", ez.FEED_URL, ez.parse_feed), ("export", ez.EXPORT_URL, ez.parse_export)):
        try:
            got, bad = parse(await _get_text(session, url, headers, sec=False))
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed(f"collector.civic.easa_czib.{name}", e, logger)
            continue
        rejected += bad
        (feed if name == "feed" else records).extend(got)  # type: ignore[arg-type]
    if rejected:
        dropped("collector.civic.easa_czib", f"{rejected} rows failed validation", logger)
    bulletins = ez.merge(feed, records)
    if bulletins:
        await db.execute_many(_CZIB_UPSERT_SQL, [
            (b.nid, b.czib_id, b.revision, b.title, b.link, b.status, b.country, b.issued, b.valid_until,
             b.published, b.zone_ids, ez.SOURCE)
            for b in bulletins
        ])
    return len(bulletins), rejected
