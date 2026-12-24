"""Accounting red flags on the day they are filed.

The sweep in public_corp_wave4.py reads forty companies a pass, so it reaches each company every few months, while the bridge publishes only flags
filed in the last week. Two feeds that already list every filer close that gap:

  * the current-filings feed the firehose reads anyway carries each 8-K's item numbers, so items 4.02, 4.01 and 3.01 cost no request;
  * EDGAR's daily form index lists every late-filing notice (NT 10-K, NT 10-Q, NT 20-F), one request a day.

Rows go to sec_accounting_red_flags; the bridge publishes from there, so a flag is stored before it is sent. With RED_FLAGS_LIVE=1 a flagged 8-K is
sent from here as soon as it is stored, at the SEC's acceptance time, and the bridge then finds it already sent. The sweep stays for history. SEC
requests wait for sec_slot().
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Mapping, Optional, Set

import aiohttp

from shared.utils import collection_switches
from shared.utils import edgar_gap as eg
from shared.utils import public_cyber_health_infra as pchi
from shared.utils.bar_holes import recent_sessions
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.filing_time import parse_accepted
from shared.utils.public_event_bridge import SEEN_SEC, build_sec_red_flag_emissions, seen_key
from shared.utils.quiet_failures import swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.filings.red_flags")

FLAG_ITEMS = frozenset({"4.02", "4.01", "3.01"})
NT_FORMS = ("NT 10-K", "NT 10-Q", "NT 20-F")
NT_DAYS = 5                                     # inside the bridge's seven-day look-back
NT_DONE_KEY = "sentinel:red_flags:nt_index:"
_MAX_STORED = 20_000

COLUMNS = ("accession", "ticker", "cik", "form", "flag_type", "severity", "filed_date", "summary", "source_url")
UPSERT = """
    INSERT INTO sec_accounting_red_flags (
        accession, ticker, cik, form, flag_type, severity, filed_date, summary, source_url
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
    ON CONFLICT (accession) DO UPDATE SET
        severity = EXCLUDED.severity,
        summary = EXCLUDED.summary,
        ingested_at = NOW()
"""


def flag_rows(records: Iterable[Mapping[str, Any]], cik_ticker: Mapping[str, str]) -> List[tuple]:
    """Table rows for the flagged filings of listed companies. Records carry form, accession_number, cik, items and filed_at (or a date)."""
    out: List[tuple] = []
    for r in records:
        cik = str(r.get("cik") or "").lstrip("0")
        ticker = cik_ticker.get(cik)
        if not ticker:
            continue
        one = {"filings": {"recent": {"form": [r["form"]], "accessionNumber": [r["accession_number"]],
                                      "filingDate": [str(r.get("filed_at") or "")[:10]], "items": [",".join(r.get("items") or ())]}}}
        for f in pchi.parse_sec_red_flags(one, ticker=ticker, cik=cik):
            out.append((f["accession"], f["ticker"], f["cik"], f["form"], f["flag_type"], f["severity"], f["filed_date"], f["summary"],
                        f["source_url"]))
    return out


class FeedFlags:
    """Stores the flagged 8-Ks of each firehose read, once each."""

    def __init__(self, database: Callable[[], Awaitable[Any]], cik_ticker: Callable[[], Mapping[str, str]], producer: Any = None, raw_redis: Any = None):
        self._database, self._cik_ticker, self._producer, self._redis = database, cik_ticker, producer, raw_redis
        self._stored: Set[str] = set()

    async def __call__(self, records: Iterable[Mapping[str, Any]]) -> int:
        new = [r for r in records if FLAG_ITEMS & set(r.get("items") or ()) and r["accession_number"] not in self._stored]
        registry = self._cik_ticker() if new else {}
        if not registry:                        # nothing flagged, or the company list has not loaded: the next read offers them again
            return 0
        try:
            rows = flag_rows(new, registry)
            if rows:
                await (await self._database()).execute_many(UPSERT, rows)
        except Exception as exc:
            swallowed("collector_filings.red_flag_feed", exc, logger)
            return 0
        if len(self._stored) > _MAX_STORED:
            self._stored.clear()
        self._stored.update(r["accession_number"] for r in new)
        if rows and self._producer is not None and self._redis is not None and collection_switches.on(collection_switches.RED_FLAGS_LIVE):
            await self._send(rows, {r["accession_number"]: r.get("filed_at") for r in new})
        return len(rows)

    async def _send(self, rows: List[tuple], filed_at: Mapping[str, Any]) -> None:
        """The bridge's own event for each flag, with the time of day the bridge does not have. One that cannot be sent is left for the bridge."""
        flags = [dict(zip(COLUMNS, row)) for row in rows]
        for flag in flags:
            accepted = parse_accepted(filed_at.get(flag["accession"]))
            if accepted is None:
                continue
            for topic, key, payload in build_sec_red_flag_emissions([{**flag, "filed_date": accepted}]):
                mark = seen_key(payload["event_id"])
                try:
                    if not await self._redis.set(mark, "1", nx=True, ex=SEEN_SEC):
                        continue
                    try:
                        await self._producer.send(topic, payload, key=key)
                        _collector_metrics("collector-filings").ingested()
                    except Exception:
                        await self._redis.delete(mark)
                        raise
                except Exception as exc:
                    swallowed("collector_filings.red_flag_send", exc, logger, detail=flag["accession"])


async def poll_late_filing_notices(db: Any, session: aiohttp.ClientSession, headers: Dict[str, str], cik_ticker: Mapping[str, str],
                                   raw_redis: Any = None, now: Optional[datetime] = None) -> int:
    """Late-filing notices from the daily index of each recent session not read yet. An index not posted yet is tried on the next pass."""
    if not cik_ticker:
        return 0
    stored = 0
    for day in recent_sessions(now or datetime.now(timezone.utc), NT_DAYS):
        done_key = f"{NT_DONE_KEY}{day.isoformat()}"
        try:
            if raw_redis is not None and await raw_redis.get(done_key):
                continue
            await sec_slot()
            async with session.get(eg.daily_index_url(day), headers=headers, timeout=aiohttp.ClientTimeout(total=60)) as resp:
                if resp.status != 200:
                    _collector_metrics("collector-filings").upstream_error("sec_daily_index")
                    logger.warning("EDGAR's daily index for %s could not be read: HTTP %s", day, resp.status)
                    continue
                text = await resp.text()
            records = [{"form": form, "accession_number": accession, "cik": cik, "filed_at": day.isoformat()}
                       for form in NT_FORMS for cik, accessions in eg.parse_form_index(text, form).items() for accession in accessions]
            rows = flag_rows(records, cik_ticker)
            if rows:
                await db.execute_many(UPSERT, rows)
            stored += len(rows)
            if raw_redis is not None:
                await raw_redis.set(done_key, str(len(rows)), ex=30 * 86400)
        except Exception as exc:
            swallowed("collector_filings.nt_index", exc, logger, detail=str(day))
    return stored


__all__ = ["FeedFlags", "UPSERT", "flag_rows", "poll_late_filing_notices"]
