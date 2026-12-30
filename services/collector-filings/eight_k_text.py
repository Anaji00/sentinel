"""Every listed company's 8-K, by company number, with what it says. Record only: nothing here is published.

Two uses of the feed the firehose reads anyway (one table, eight_k_filings):

  * the shadow of matching by company number. The live path matches a filer by its name and leaves out the names it cannot match. Each listed 8-K
    is stored with `live_ticker`, what the name gave; NULL is a filing the platform and the trader's 8-K veto never saw. The veto reads events, not
    this table, so nothing here can change a trade. scripts/report_eight_k_text.py counts them;
  * the text. For stocks with a price, the passage under each item and the press release are read, newest first: three requests a filing, each
    waiting for sec_slot().
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Mapping, Optional, Set, Tuple

import aiohttp

from shared.utils import eight_k_text as ek
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.filing_extract import pick_documents
from shared.utils.filing_time import parse_accepted
from shared.utils.form4 import index_json_url
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.filings.eight_k_text")

POLL_SEC = 60
REFUSED_WAIT_SEC = 15 * 60
BATCH = 20
MAX_DOCUMENT_CHARS = 5_000_000
_MAX_REMEMBERED = 20_000

_INSERT_SQL = """
    INSERT INTO eight_k_filings (accession, cik, ticker, company_name, form, items, filed_at, live_ticker, index_url, text_status)
    SELECT $1::text, $2::text, $3::text, $4::text, $5::text, $6::text[], $7::timestamptz, $8::text, $9::text,
           CASE WHEN EXISTS (SELECT 1 FROM daily_bars WHERE ticker = ANY($10::text[]) AND day > CURRENT_DATE - 14) THEN 'pending' ELSE 'not_priced' END
    ON CONFLICT (accession) DO NOTHING
"""
_TODO_SQL = """
    SELECT accession, ticker, items, index_url, attempts FROM eight_k_filings
    WHERE text_status = 'pending' AND next_try_at <= NOW() ORDER BY filed_at DESC NULLS LAST LIMIT $1
"""
_STORE_SQL = """
    UPDATE eight_k_filings SET text_status = $2, item_text = $3::jsonb, release_text = $4, release_truncated = $5, release_url = $6, document_url = $7,
        read_at = NOW(), attempts = attempts + 1, last_error = NULL
    WHERE accession = $1
"""
_FAILED_SQL = "UPDATE eight_k_filings SET text_status = $2, next_try_at = $3, attempts = $4, last_error = $5 WHERE accession = $1"


class Refused(Exception):
    """The SEC answered 403 or 429: a limit on us, not a fault of the filing."""


class FeedRecorder:
    """Stores each listed company's 8-K from a firehose read, once each."""

    def __init__(self, database: Callable[[], Awaitable[Any]], cik_ticker: Callable[[], Mapping[str, str]],
                 by_name: Callable[[str], Optional[str]]):
        self._database, self._cik_ticker, self._by_name = database, cik_ticker, by_name
        self._stored: Set[str] = set()

    async def __call__(self, records: Iterable[Mapping[str, Any]]) -> int:
        new = [r for r in records if r["accession_number"] not in self._stored]
        registry = self._cik_ticker() if new else {}
        if not registry:                        # nothing new, or the company list has not loaded: the next read offers them again
            return 0
        try:
            rows, missed = [], 0
            for cik, ticker, r in ek.new_filings(new, registry):
                live = self._by_name(str(r["company_name"]))
                missed += live is None
                rows.append((r["accession_number"], cik, ticker, r["company_name"], r["form"], list(r.get("all_items") or r.get("items") or []),
                             parse_accepted(r.get("filed_at")), live, r["index_url"], ek.price_symbols(ticker)))
            if rows:
                await (await self._database()).execute_many(_INSERT_SQL, rows)
        except Exception as exc:
            swallowed("collector_filings.eight_k_text.record", exc, logger)
            return 0
        if missed:
            _collector_metrics("collector-filings").rejected("8k_name_not_matched", missed)
        if len(self._stored) > _MAX_REMEMBERED:
            self._stored.clear()
        self._stored.update(r["accession_number"] for r in new)
        return len(rows)


async def _get(session: aiohttp.ClientSession, url: str, headers: Mapping[str, str], as_json: bool = False) -> Any:
    await sec_slot()
    sent = {k: v for k, v in headers.items() if k.lower() != "host"}
    async with session.get(url, headers=sent, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        if resp.status in (403, 429):
            raise Refused(f"HTTP {resp.status}")
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} for {url}")
        return await resp.json(content_type=None) if as_json else (await resp.text(errors="replace"))[:MAX_DOCUMENT_CHARS]


async def read_filing(session: aiohttp.ClientSession, headers: Mapping[str, str], row: Mapping[str, Any]) -> Tuple[Any, ...]:
    """The values _STORE_SQL sets for one filing."""
    index = index_json_url(str(row["index_url"]))
    if not index:
        raise ValueError("the filing's address could not be read")
    listing = await _get(session, index, headers, as_json=True)
    names = [str(i.get("name")) for i in ((listing or {}).get("directory") or {}).get("item") or []]
    picked = pick_documents(names, str(row["accession"]))
    if not picked["body"] and not picked["release"]:
        raise ValueError("no document listed yet")
    base = index.rsplit("/", 1)[0]
    urls = {k: f"{base}/{name}" if name else None for k, name in picked.items()}
    passages: Dict[str, str] = {}
    release, cut = None, False
    if urls["body"]:
        passages = await asyncio.to_thread(ek.item_passages, await _get(session, urls["body"], headers), row["items"] or [])
    if urls["release"]:
        release, cut = await asyncio.to_thread(ek.release_text, await _get(session, urls["release"], headers))
    status = ek.STORED if passages or release else ek.NO_TEXT
    return status, passages, release, cut, urls["release"], urls["body"]


async def read_pending(db: Any, session: aiohttp.ClientSession, headers: Mapping[str, str], now: Optional[datetime] = None) -> Dict[str, int]:
    """One pass over the filings waiting to be read. A refusal ends the pass and costs no filing an attempt."""
    out = {"stored": 0, "no_text": 0, "failed": 0, "refused": 0}
    for row in await db.query(_TODO_SQL, BATCH) or []:
        accession = str(row["accession"])
        try:
            values = await read_filing(session, headers, row)
            await db.execute(_STORE_SQL, accession, *values)
            if values[0] == ek.NO_TEXT:
                dropped("collector_filings.eight_k_text.no_text", "an 8-K was read but no passage was found in it", logger, detail=accession)
            out[values[0]] += 1
        except Refused as exc:
            _collector_metrics("collector-filings").upstream_error("sec_8k_text")
            logger.warning("The SEC refused an 8-K document (%s); reading stops for %d minutes.", exc, REFUSED_WAIT_SEC // 60)
            out["refused"] = 1
            break
        except Exception as exc:
            out["failed"] += 1
            swallowed("collector_filings.eight_k_text.read", exc, logger, detail=accession)
            attempts = int(row["attempts"] or 0) + 1
            status, again = ek.after_failure(attempts, now or datetime.now(timezone.utc))
            if status == ek.PARKED:
                dropped("collector_filings.eight_k_text.parked", "an 8-K could not be read and is not tried again", logger, detail=accession)
            await db.execute(_FAILED_SQL, accession, status, again, attempts, str(exc)[:300])
    return out


async def run_forever(database: Callable[[], Awaitable[Any]], session: aiohttp.ClientSession, headers: Mapping[str, str]) -> None:
    while True:
        wait = POLL_SEC
        try:
            done = await read_pending(await database(), session, headers)
            if done["refused"]:
                wait = REFUSED_WAIT_SEC
            if any(done.values()):
                logger.info("8-K text: %s", done)
        except Exception as exc:
            swallowed("collector_filings.eight_k_text.pass", exc, logger)
        await asyncio.sleep(wait)


__all__: List[str] = ["FeedRecorder", "Refused", "read_filing", "read_pending", "run_forever"]
