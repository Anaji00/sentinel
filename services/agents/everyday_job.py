"""
services/agents/everyday_job.py

Collects the public data behind the reader's morning page (reports/Everyday reader features - 16 Dec.md) into Redis, so the API
gateway never calls an outside service inside a request: it only reads these keys (services/api_gateway/routes/everyday.py).

Four tasks, each on its own interval, each run capped:

- calendar (every 3 h): BLS's schedule pages for five releases (with the contact address BLS asks automated clients for, the owner's
  choice of 16 Dec), BEA's release schedule (this year and next), the Fed's FOMC calendar page, TreasuryDirect's upcoming auctions. FRED
  is not used (its terms are not accepted).
- counties (daily): federal spending by county for every state, this fiscal year and the year before (USAspending), 104 requests.
- county detail (every 3 h): agencies, largest recipients, contracts and grants for up to COUNTIES_PER_RUN counties not yet collected
  (largest or highest per resident first), and whether one recipient got more than half the county's money (lm.one_award); a county
  that fails FORM_D_MAX_TRIES times is parked for a week. A detail stored before recipients were read counts as not collected.
- raises (every 3 h): Form D filings by state over the last 14 days from EDGAR full-text search (up to three pages a state), then up
  to FORM_D_DOCS_PER_RUN filing documents not yet read; a document that fails three times is parked. Every SEC request goes through
  sec_slot() with SEC_USER_AGENT.

- stakes (every 3 h): business addresses of the issuers named in the stored 13D/13G events of the last 30 days, from EDGAR's
  submissions file, at most ls.ISSUERS_PER_RUN new issuers a run, each through sec_slot(); an issuer that fails three times is parked.
- county jobs (daily): BLS LAUS county unemployment from the current five-year flat file, downloaded only when its Last-Modified date
  has changed, streamed with a size cap and parsed in a thread; one Redis key per state.

Measurement and display only: nothing here feeds an alert, a score, a Kafka topic or the trader, and no model is called. Every failure
is counted (swallowed/dropped); a failed task is tried again after RETRY_AFTER_FAIL_SEC, not on every loop. It shares the factor model's
asyncio.gather, so run() never returns or raises (only cancellation ends it), each task is bounded by TASK_TIMEOUT_SEC, every request by
HTTP_TIMEOUT_S, and document parsing runs in a thread.
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

import aiohttp

from shared.utils import county_jobs as cj
from shared.utils import local_money as lm
from shared.utils import local_companies as lc
from shared.utils import local_stakes as ls
from shared.utils import whats_coming as wc
from shared.utils.entity_resolution import canonical_key, resolve_entity
from shared.utils.instrument_reach import quoted_company_tickers
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("agent.everyday")

NY = ZoneInfo("America/New_York")
START_DELAY_SEC = 300
LOOP_SEC = 900
RETRY_AFTER_FAIL_SEC = 1800
HTTP_TIMEOUT_S = 30
TASK_TIMEOUT_SEC = 3600
PUBLIC_PAUSE_SEC = 0.5          # between USAspending, BEA and TreasuryDirect requests
BLS_PAUSE_SEC = 3.0             # between the five BLS schedule pages
PUBLIC_UA = "Sentinel-Intelligence-Platform/1.0 (self-hosted market dashboard)"

CALENDAR_EVERY_SEC = 3 * 3600
COUNTIES_EVERY_SEC = 24 * 3600
DETAIL_EVERY_SEC = 3 * 3600
RAISES_EVERY_SEC = 3 * 3600
STAKES_EVERY_SEC = 3 * 3600
JOBS_EVERY_SEC = 24 * 3600
HQ_EVERY_SEC = 3 * 3600
BIOTECH_EVERY_SEC = 12 * 3600
BIOTECH_TTL = 3 * 86400
SPONSORS_PER_RUN = 250            # distinct trial sponsors matched to a ticker per run (alias registry reads, no web requests)

CALENDAR_TTL = 3 * 86400
FOMC_TTL = 30 * 86400
COUNTIES_TTL = 10 * 86400
DETAIL_TTL = 21 * 86400          # a county's detail is collected again three weeks later
DETAIL_PARKED_TTL = 7 * 86400
RAISES_LIST_TTL = 2 * 86400
FORM_D_TTL = 30 * 86400
TRIES_TTL = 7 * 86400
ADDRESS_TTL = 30 * 86400
ADDRESS_PARKED_TTL = 7 * 86400
JOBS_TTL = 45 * 86400
LAUS_MAX_BYTES = 150 * 1024 * 1024    # the current five-year file is 42 MB; a file past this is refused, not read
LAUS_CHUNK = 1 << 20

COUNTIES_PER_RUN = 120
EFTS_PAGES = 3
EFTS_PAGE_SIZE = 100
FORM_D_DOCS_PER_RUN = 300
DETAIL_AWARDS = 8
DETAIL_AGENCIES = 10
DETAIL_RECIPIENTS = 5

BEA_SCHEDULE_URLS = ("https://www.bea.gov/news/schedule", "https://www.bea.gov/news/schedule/next-year")
BLS_SCHEDULE_URL = "https://www.bls.gov/schedule/news_release/{slug}.htm"
FOMC_URL = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
AUCTIONS_URL = "https://www.treasurydirect.gov/TA_WS/securities/upcoming"
TRIALS_URL = "https://clinicaltrials.gov/api/v2/studies"
FDA_CALENDAR_URL = "https://www.fda.gov/datatables-json/advisory-committee-calendar-json"
USASPENDING = "https://api.usaspending.gov/api/v2"
EFTS_URL = "https://efts.sec.gov/LATEST/search-index"
LAST_RUN_KEY = "sentinel:everyday:last_run:"

_AUCTION_FIELDS = ("cusip", "competitiveAuctionCloseDate", "auctionDate", "competitiveAuctionCloseTime", "securityType", "securityTerm",
                   "type", "offeringAmount", "reopening", "cashManagementBill")
_AWARD_FIELDS = ["Award ID", "Recipient Name", "Award Amount", "Awarding Agency", "Description", "Start Date", "generated_internal_id"]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class EverydayJob:
    def __init__(self, db: Any, redis: Any) -> None:
        self.db = db
        self.redis = redis
        self.raw = getattr(redis, "raw", redis)
        self._session: Optional[aiohttp.ClientSession] = None

    # ── plumbing ──

    async def _http(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT_S))
        return self._session

    async def _fetch(self, url: str, *, params: Optional[Dict[str, Any]] = None, body: Optional[Dict[str, Any]] = None,
                     headers: Optional[Dict[str, str]] = None, as_text: bool = False) -> Any:
        """GET, or POST with a JSON body; raises on anything but 200 so the caller counts it."""
        session = await self._http()
        hdrs = {"User-Agent": PUBLIC_UA, **(headers or {})}
        req = session.post(url, json=body, headers=hdrs) if body is not None else session.get(url, params=params, headers=hdrs)
        async with req as resp:
            if resp.status != 200:
                raise RuntimeError(f"{url} answered {resp.status}")
            return await resp.text() if as_text else await resp.json(content_type=None)

    async def _last_modified(self, url: str, headers: Dict[str, str]) -> Optional[str]:
        """The Last-Modified header from a HEAD request; raises on anything but 200."""
        session = await self._http()
        async with session.head(url, headers=headers) as resp:
            if resp.status != 200:
                raise RuntimeError(f"{url} answered {resp.status}")
            return resp.headers.get("Last-Modified")

    async def _download(self, url: str, headers: Dict[str, str], max_bytes: int) -> bytes:
        """A file read in chunks, refused once it passes max_bytes. The 30 s timeout covers connecting and each read, not the whole
        transfer, so a 42 MB file can finish."""
        session = await self._http()
        timeout = aiohttp.ClientTimeout(total=None, connect=HTTP_TIMEOUT_S, sock_read=HTTP_TIMEOUT_S)
        buf = bytearray()
        async with session.get(url, headers=headers, timeout=timeout) as resp:
            if resp.status != 200:
                raise RuntimeError(f"{url} answered {resp.status}")
            async for chunk in resp.content.iter_chunked(LAUS_CHUNK):
                buf.extend(chunk)
                if len(buf) > max_bytes:
                    raise ValueError(f"{url} is larger than {max_bytes} bytes")
        return bytes(buf)

    @staticmethod
    def _sec_headers() -> Dict[str, str]:
        ua = os.getenv("SEC_USER_AGENT") or ""
        if not ua:
            raise RuntimeError("SEC_USER_AGENT is not set")
        return {"User-Agent": ua, "Accept-Encoding": "gzip, deflate"}

    async def _put(self, key: str, value: Any, ttl: int) -> None:
        await self.raw.set(key, json.dumps(value), ex=int(ttl))

    async def _get(self, key: str) -> Optional[Any]:
        blob = await self.raw.get(key)
        return json.loads(blob) if blob else None

    async def _stored_once(self, tries_key: str, item: str, key: str, value: Any, ttl: int, where: str) -> bool:
        """Stores one item's result and clears its try count; a Redis error is counted and ends only this item, not the run."""
        try:
            await self._put(key, value, ttl)
            await self.raw.hdel(tries_key, item)
            return True
        except Exception as exc:
            swallowed(where + ".store", exc, logger)
            return False

    async def _failed_once(self, tries_key: str, item: str, park_key: str, parked: Any, park_ttl: int, where: str) -> None:
        """Counts one failed try at an item and parks it after lm.give_up's limit. Contained: a Redis error here is counted and
        the run goes on to the next item (code review, 17 Dec 2026)."""
        try:
            tries = int(await self.raw.hincrby(tries_key, item, 1))
            await self.raw.expire(tries_key, TRIES_TTL)
            if lm.give_up(tries):
                dropped(where, "parked_after_retries", logger, detail=item)
                await self._put(park_key, parked, park_ttl)
                await self.raw.hdel(tries_key, item)
        except Exception as exc:
            swallowed(where + ".tries", exc, logger)

    async def _due(self, name: str, every: int) -> bool:
        last = await self.raw.get(LAST_RUN_KEY + name)
        try:
            return last is None or time.time() - float(last) >= every
        except (TypeError, ValueError):
            return True

    async def _mark(self, name: str, every: int, failed: bool) -> None:
        """Record a run; a failed run is due again after RETRY_AFTER_FAIL_SEC instead of the full interval."""
        at = time.time() - (every - RETRY_AFTER_FAIL_SEC if failed else 0)
        await self.raw.set(LAST_RUN_KEY + name, str(at), ex=int(every * 4))

    def tasks(self) -> Sequence[Tuple[str, int, Callable[[], Awaitable[None]]]]:
        return (("calendar", CALENDAR_EVERY_SEC, self.calendar), ("counties", COUNTIES_EVERY_SEC, self.counties),
                ("county_detail", DETAIL_EVERY_SEC, self.county_detail), ("raises", RAISES_EVERY_SEC, self.raises),
                ("stakes", STAKES_EVERY_SEC, self.stakes), ("county_jobs", JOBS_EVERY_SEC, self.county_jobs),
                ("hq", HQ_EVERY_SEC, self.hq), ("biotech", BIOTECH_EVERY_SEC, self.biotech))

    async def tick(self) -> None:
        """One pass: every due task runs once; one task's failure is counted and the others still run."""
        for name, every, task in self.tasks():
            try:
                if not await self._due(name, every):
                    continue
            except Exception as exc:
                swallowed("agent.everyday.due", exc, logger, variant=name)
                continue
            failed = False
            try:
                await asyncio.wait_for(task(), TASK_TIMEOUT_SEC)
            except Exception as exc:
                failed = True
                swallowed("agent.everyday.task", exc, logger, variant=name)
            try:
                await self._mark(name, every, failed)
            except Exception as exc:
                swallowed("agent.everyday.mark", exc, logger, variant=name)

    async def run(self) -> None:
        """Runs for the life of the process. Any error is counted and the loop goes on, so the factor model's gather never sees it."""
        await asyncio.sleep(START_DELAY_SEC)
        while True:
            try:
                await self.tick()
            except Exception as exc:
                swallowed("agent.everyday.loop", exc, logger)
            await asyncio.sleep(LOOP_SEC)

    # ── calendar ──

    async def calendar(self) -> None:
        """The three schedules, each stored on its own; a failed one is counted and keeps its last copy until it expires. Raises when
        all three failed, so the task is tried again sooner."""
        ok = 0
        for name, step in (("bls", self._bls_schedule), ("bea", self._bea_schedule), ("fomc", self._fomc), ("auctions", self._auctions)):
            try:
                await step()
                ok += 1
            except Exception as exc:
                swallowed("agent.everyday.calendar", exc, logger, variant=name)
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        if ok == 0:
            raise RuntimeError("no calendar source answered")

    async def _bls_schedule(self) -> None:
        """One page per release in wc.BLS_RELEASES. BLS refuses automated requests without a contact address, so these carry the same
        User-Agent as SEC requests. One page's failure is counted and the others are kept."""
        headers = self._sec_headers()
        rows: List[Dict[str, Any]] = []
        for slug in wc.BLS_RELEASES:
            try:
                html = await self._fetch(BLS_SCHEDULE_URL.format(slug=slug), headers=headers, as_text=True)
                got = await asyncio.to_thread(wc.parse_bls_schedule, html, slug)
                if not got:
                    raise ValueError(f"BLS schedule page {slug} parsed to no rows")
                rows.extend(got)
            except Exception as exc:
                swallowed("agent.everyday.bls", exc, logger, variant=slug)
            await asyncio.sleep(BLS_PAUSE_SEC)
        if not rows:
            raise RuntimeError("no BLS schedule page answered")
        await self._put(wc.BLS_SCHEDULE_KEY, {"at": _now_iso(), "rows": rows}, CALENDAR_TTL)

    async def _bea_schedule(self) -> None:
        """This year's schedule is required; next year's (published in the autumn) is added when it answers, so the window can cross
        New Year."""
        rows: List[Dict[str, Any]] = []
        for i, url in enumerate(BEA_SCHEDULE_URLS):
            try:
                html = await self._fetch(url, as_text=True)
                rows.extend(await asyncio.to_thread(wc.parse_bea_schedule, html))
            except Exception as exc:
                if i == 0:
                    raise
                swallowed("agent.everyday.bea", exc, logger, variant="next_year")
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        if not rows:
            raise ValueError("BEA schedule parsed to no releases")
        await self._put(wc.BEA_SCHEDULE_KEY, {"at": _now_iso(), "rows": rows}, CALENDAR_TTL)

    async def _fomc(self) -> None:
        html = await self._fetch(FOMC_URL, as_text=True)
        meetings = await asyncio.to_thread(wc.parse_fomc_calendar, html)
        if not meetings:
            raise ValueError("FOMC calendar page parsed to no meetings")
        rows = [{"start": m["start"].isoformat(), "end": m["end"].isoformat(), "projections": m["projections"]} for m in meetings]
        await self._put(wc.FOMC_KEY, {"at": _now_iso(), "rows": rows}, FOMC_TTL)

    async def _auctions(self) -> None:
        data = await self._fetch(AUCTIONS_URL, params={"format": "json"})
        if not isinstance(data, list):
            raise ValueError("TreasuryDirect upcoming: not a list")
        rows = [{k: r.get(k) for k in _AUCTION_FIELDS} for r in data if isinstance(r, dict)]
        await self._put(wc.AUCTIONS_KEY, {"at": _now_iso(), "rows": rows}, CALENDAR_TTL)

    # ── federal spending ──

    def _fy(self) -> int:
        return lm.fiscal_year(datetime.now(timezone.utc).astimezone(NY).date())

    async def _state_counties(self, state: str, fy: int) -> List[lm.CountyRow]:
        body = {"scope": "place_of_performance", "geo_layer": "county",
                "filters": {"time_period": [lm.fiscal_window(fy)], "place_of_performance_locations": [{"country": "USA", "state": state}]}}
        data = await self._fetch(f"{USASPENDING}/search/spending_by_geography/", body=body)
        if not isinstance(data, dict) or not isinstance(data.get("results"), list):
            raise ValueError("USAspending geography: no results list")
        return lm.county_rows(data, state)

    async def counties(self) -> None:
        """County totals for every state, this fiscal year against last. One state's failure is counted; the run goes on."""
        fy = self._fy()
        stored = 0
        for state in lm.STATES:
            try:
                cur = await self._state_counties(state, fy)
                await asyncio.sleep(PUBLIC_PAUSE_SEC)
                prev = await self._state_counties(state, fy - 1)
                before = {r["fips"]: r["amount"] for r in prev}
                rows = [{**r, "change_pct": lm.county_change(r["amount"], before.get(r["fips"]))} for r in cur]
                await self._put(lm.COUNTIES_KEY.format(state=state, fy=fy), {"at": _now_iso(), "fiscal_year": fy, "counties": rows}, COUNTIES_TTL)
                stored += 1
            except Exception as exc:
                swallowed("agent.everyday.counties", exc, logger, variant=state)
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        logger.info("everyday counties: %d of %d states stored for FY%d", stored, len(lm.STATES), fy)
        if stored == 0:
            raise RuntimeError("no state's counties were stored")

    async def county_detail(self) -> None:
        """Agencies and largest awards for the next COUNTIES_PER_RUN counties without a stored detail, most money first."""
        fy = self._fy()
        states = list(lm.STATES)
        blobs = await self.raw.mget([lm.COUNTIES_KEY.format(state=s, fy=fy) for s in states])
        by_state = {s: (json.loads(b).get("counties") or []) for s, b in zip(states, blobs) if b}
        if not by_state:
            dropped("agent.everyday.county_detail", "no_county_totals_yet", logger)
            return
        all_fips = [str(r.get("fips")) for rows in by_state.values() for r in rows]
        totals = {str(r.get("fips")): r.get("amount") for rows in by_state.values() for r in rows}
        have: List[str] = []
        for i in range(0, len(all_fips), 500):
            chunk = all_fips[i: i + 500]
            for fips, b in zip(chunk, await self.raw.mget([lm.COUNTY_KEY.format(fips=f, fy=fy) for f in chunk])):
                text = b.decode() if isinstance(b, bytes) else (b or "")
                if '"recipients"' in text or '"unavailable"' in text:
                    have.append(fips)
        stored = 0
        for fips in lm.counties_due(by_state, have, COUNTIES_PER_RUN):
            try:
                detail = await self._county(fips, fy, totals.get(fips))
                await self._put(lm.COUNTY_KEY.format(fips=fips, fy=fy), {"at": _now_iso(), **detail}, DETAIL_TTL)
                await self.raw.hdel(lm.COUNTY_TRIES_KEY, fips)
                stored += 1
            except Exception as exc:
                swallowed("agent.everyday.county_detail", exc, logger)
                await self._failed_once(lm.COUNTY_TRIES_KEY, fips, lm.COUNTY_KEY.format(fips=fips, fy=fy),
                                        {"at": _now_iso(), "unavailable": True}, DETAIL_PARKED_TTL, "agent.everyday.county_detail")
        logger.info("everyday county detail: %d stored, %d of %d counties held", stored, len(have) + stored, len(all_fips))

    async def _county(self, fips: str, fy: int, total: Optional[float]) -> Dict[str, Any]:
        place = [{"country": "USA", "state": lm.STATE_BY_FIPS[fips[:2]], "county": fips[2:]}]
        window = [lm.fiscal_window(fy)]

        def awards(codes: List[str]) -> Dict[str, Any]:
            return {"limit": DETAIL_AWARDS, "page": 1, "sort": "Award Amount", "order": "desc", "fields": _AWARD_FIELDS,
                    "filters": {"award_type_codes": codes, "time_period": window, "place_of_performance_locations": place}}

        ag = await self._fetch(f"{USASPENDING}/search/spending_by_category/awarding_agency/",
                               body={"limit": DETAIL_AGENCIES, "filters": {"time_period": window, "place_of_performance_locations": place}})
        await asyncio.sleep(PUBLIC_PAUSE_SEC)
        con = await self._fetch(f"{USASPENDING}/search/spending_by_award/", body=awards(["A", "B", "C", "D"]))
        await asyncio.sleep(PUBLIC_PAUSE_SEC)
        gr = await self._fetch(f"{USASPENDING}/search/spending_by_award/", body=awards(["02", "03", "04", "05"]))
        await asyncio.sleep(PUBLIC_PAUSE_SEC)
        rc = await self._fetch(f"{USASPENDING}/search/spending_by_category/recipient/",
                               body={"limit": DETAIL_RECIPIENTS, "filters": {"time_period": window, "place_of_performance_locations": place}})
        await asyncio.sleep(PUBLIC_PAUSE_SEC)
        for name, payload in (("agencies", ag), ("contracts", con), ("grants", gr), ("recipients", rc)):
            if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
                raise ValueError(f"USAspending {name}: no results list")
        contracts, grants, recipients = lm.award_rows(con), lm.award_rows(gr), lm.recipient_rows(rc)
        return {"agencies": lm.agency_rows(ag), "contracts": contracts, "grants": grants, "recipients": recipients,
                "one_award": lm.one_award(total, recipients, contracts + grants)}

    # ── Form D ──

    async def raises(self) -> None:
        """Form D listings per state for the last RAISES_DAYS days, then the documents not yet read, at most FORM_D_DOCS_PER_RUN."""
        end = datetime.now(timezone.utc).astimezone(NY).date()
        start = end - timedelta(days=lm.RAISES_DAYS - 1)
        headers = {**self._sec_headers(), "Accept": "application/json"}
        hits_all: List[lm.FormDHit] = []
        listed = 0
        for state in lm.STATES:
            try:
                hits, total = await self._efts_state(state, start, end, headers)
                await self._put(lm.RAISES_KEY.format(state=state), {"at": _now_iso(), "from": start.isoformat(), "to": end.isoformat(),
                                                                    "total": total, "hits": hits}, RAISES_LIST_TTL)
                hits_all.extend(hits)
                listed += 1
            except Exception as exc:
                swallowed("agent.everyday.efts", exc, logger, variant=state)
        if listed == 0:
            raise RuntimeError("no state's Form D listing was stored")
        await self._read_documents(hits_all)

    async def _efts_state(self, state: str, start: date, end: date, headers: Mapping[str, str]) -> Tuple[List[lm.FormDHit], int]:
        hits: List[lm.FormDHit] = []
        total = 0
        for page in range(EFTS_PAGES):
            params = {"forms": "D", "dateRange": "custom", "startdt": start.isoformat(), "enddt": end.isoformat(),
                      "locationCodes": state, "from": str(page * EFTS_PAGE_SIZE)}
            await sec_slot()
            data = await self._fetch(EFTS_URL, params=params, headers=dict(headers))
            if not isinstance(data, dict):
                raise ValueError("EDGAR full-text search: not an object")
            got, total = lm.efts_hits(data)
            hits.extend(got)
            if not got or len(hits) >= total:
                break
        return hits, total

    async def _read_documents(self, hits: Sequence[lm.FormDHit]) -> None:
        by_accession: Dict[str, lm.FormDHit] = {}
        for h in hits:
            by_accession.setdefault(h["accession"], h)
        uniq = list(by_accession.values())
        todo: List[lm.FormDHit] = []
        for i in range(0, len(uniq), 500):
            chunk = uniq[i: i + 500]
            for h, b in zip(chunk, await self.raw.mget([lm.FORM_D_KEY + h["accession"] for h in chunk])):
                if not b:
                    todo.append(h)
        headers = self._sec_headers()
        read = 0
        for h in sorted(todo, key=lambda x: x.get("file_date") or "", reverse=True)[:FORM_D_DOCS_PER_RUN]:
            facts: Optional[Dict[str, Any]] = None
            try:
                await sec_slot()
                text = await self._fetch(lm.form_d_doc_url(h["cik"], h["accession"]), headers=headers, as_text=True)
                facts = await asyncio.to_thread(lm.parse_form_d, text)
                if facts is None:
                    dropped("agent.everyday.form_d", "unreadable_document", logger, detail=h["accession"])
            except Exception as exc:
                swallowed("agent.everyday.form_d", exc, logger)
            if facts is not None and await self._stored_once(lm.FORM_D_TRIES_KEY, h["accession"], lm.FORM_D_KEY + h["accession"],
                                                             facts, FORM_D_TTL, "agent.everyday.form_d"):
                read += 1
                continue
            await self._failed_once(lm.FORM_D_TRIES_KEY, h["accession"], lm.FORM_D_KEY + h["accession"], {"unreadable": True},
                                    FORM_D_TTL, "agent.everyday.form_d")
        logger.info("everyday Form D: %d listed, %d to read, %d read this run", len(uniq), len(todo), read)

    # ── stakes near you ──

    async def stakes(self) -> None:
        """Addresses for the issuers in the last STAKE_DAYS days of 13D/13G events that have none stored, newest filings first."""
        if self.db is None:
            raise RuntimeError("no database for the stored 13D/13G events")
        events = await self.db.query(ls.STAKES_SQL, ls.STAKE_DAYS) or []
        rows = [r for r in (ls.stake_row(dict(e)) for e in events) if r is not None]
        ciks = list(dict.fromkeys(r["cik"] for r in rows))
        have: List[str] = []
        for i in range(0, len(ciks), 500):
            chunk = ciks[i: i + 500]
            for cik, b in zip(chunk, await self.raw.mget([ls.ADDRESS_KEY + c for c in chunk])):
                if b:
                    have.append(cik)
        due = ls.issuers_due(rows, have, ls.ISSUERS_PER_RUN)
        found = await self._look_up_addresses(due)
        logger.info("everyday stakes: %d filings, %d issuers, %d looked up, %d found", len(rows), len(ciks), len(due), found)

    async def _look_up_addresses(self, due: Sequence[str]) -> int:
        """Business addresses from EDGAR for these filers, each through sec_slot(); a filer that keeps failing is parked a week.
        Shared by the stakes panel and the companies panel (one cache, one rate limit)."""
        headers = self._sec_headers()
        found = 0
        for cik in due:
            addr: Optional[Dict[str, Any]] = None
            try:
                await sec_slot()
                text = await self._fetch(ls.submissions_url(cik), headers=headers, as_text=True)
                addr = await asyncio.to_thread(lambda t=text: ls.parse_address(json.loads(t)))
                if addr is None:
                    dropped("agent.everyday.issuer", "no_business_address", logger, detail=cik)
            except Exception as exc:
                swallowed("agent.everyday.issuer", exc, logger)
            if addr is not None and await self._stored_once(ls.ADDRESS_TRIES_KEY, cik, ls.ADDRESS_KEY + cik, addr, ADDRESS_TTL,
                                                            "agent.everyday.issuer"):
                found += 1
                continue
            await self._failed_once(ls.ADDRESS_TRIES_KEY, cik, ls.ADDRESS_KEY + cik, {"unknown": True}, ADDRESS_PARKED_TTL,
                                    "agent.everyday.issuer")
        return found

    # ── companies near the reader (N3, N8) ──

    async def hq(self) -> None:
        """Home addresses for every numbers-card company, then the ticker -> address hash the companies panel and the stock card read."""
        if self.db is None:
            raise RuntimeError("no database for the card's companies")
        pairs = [(str(r["ticker"]), c) for r in await self.db.query(lc.CARD_COMPANIES_SQL) or []
                 if (c := ls.cik_of(r["cik"])) is not None]
        ciks = list(dict.fromkeys(c for _, c in pairs))
        stored: Dict[str, Optional[Dict[str, Any]]] = {}
        for i in range(0, len(ciks), 500):
            chunk = ciks[i: i + 500]
            for cik, b in zip(chunk, await self.raw.mget([ls.ADDRESS_KEY + c for c in chunk])):
                if b:
                    stored[cik] = json.loads(b)
        due = lc.due_ciks(pairs, stored, lc.HQ_PER_RUN)
        found = await self._look_up_addresses(due)
        for i in range(0, len(due), 500):
            chunk = due[i: i + 500]
            for cik, b in zip(chunk, await self.raw.mget([ls.ADDRESS_KEY + c for c in chunk])):
                if b:
                    stored[cik] = json.loads(b)
        entries = {t: e for t, c in pairs if (e := lc.hq_entry(c, stored.get(c))) is not None}
        # A company whose address has expired and is not yet read again keeps its last entry. Addresses read on one day expire on
        # one day, and HQ_PER_RUN re-reads only 300 a run: without this the panel and the stock card lost most head offices for
        # about a day each month (code review, 17 Dec 2026). A parked {"unknown": true} address is stored, so it still drops out.
        missing = [t for t, c in pairs if c not in stored and t not in entries]
        if missing:
            try:
                for t, blob in zip(missing, await self.raw.hmget(lc.HQ_KEY, missing)):
                    if blob:
                        entries[t] = json.loads(blob)
            except Exception as exc:
                swallowed("agent.everyday.hq_keep", exc, logger)
        if entries:
            # Replaced whole, so a company that left the card or moved does not keep an old address.
            tmp = lc.HQ_KEY + ":next"
            await self.raw.delete(tmp)
            await self.raw.hset(tmp, mapping={t: json.dumps(e) for t, e in entries.items()})
            await self.raw.expire(tmp, lc.HQ_TTL)
            await self.raw.rename(tmp, lc.HQ_KEY)
        logger.info("everyday companies: %d card companies, %d addresses held, %d looked up, %d found, %d placed in a US state",
                    len(pairs), len(stored), len(due), found, len(entries))

    # ── biotech dates (N4) ──

    async def biotech(self) -> None:
        """Phase 3 completions and FDA advisory meetings for What's coming, each stored on its own; one failing keeps the other. Raises
        when both failed, so the task is tried again sooner."""
        ok = 0
        for name, step in (("trials", self._trials), ("fda", self._fda)):
            try:
                await step()
                ok += 1
            except Exception as exc:
                swallowed("agent.everyday.biotech", exc, logger, variant=name)
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        if ok == 0:
            raise RuntimeError("neither biotech source answered")

    async def _card_tickers(self) -> Set[str]:
        if self.db is None:
            return set()
        return {str(r["ticker"]).upper() for r in await self.db.query(lc.CARD_COMPANIES_SQL) or []}

    async def _company_ticker(self, name: str, card: Set[str]) -> Optional[str]:
        """A sponsor or applicant name -> a listed ticker: the alias registry with a live quote, else a name the registry maps to a
        numbers-card company. None when neither: a private or foreign-only company stays unlisted rather than guessed."""
        core = wc.sponsor_core(name)
        got = await quoted_company_tickers([name, core], self.redis)
        if got:
            return got[0]
        resolved = await resolve_entity(self.redis, core, record_display=False) if core else None
        root = str(resolved or "").split("-")[0].upper()
        return root if root and root in card and resolved != canonical_key(core) else None

    async def _trials(self) -> None:
        today = datetime.now(timezone.utc).astimezone(NY).date()
        params = wc.trial_query(today, today + timedelta(days=wc.TRIAL_HORIZON_DAYS))
        studies: List[Mapping[str, Any]] = []
        for _ in range(wc.TRIAL_MAX_PAGES):
            data = await self._fetch(TRIALS_URL, params=params)
            if not isinstance(data, dict):
                raise ValueError("ClinicalTrials.gov: not an object")
            studies.extend(data.get("studies") or [])
            token = data.get("nextPageToken")
            if not token:
                break
            params = {**params, "pageToken": str(token)}
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        rows = await asyncio.to_thread(wc.trial_rows, studies)
        card = await self._card_tickers()
        sponsors = list(dict.fromkeys(r["sponsor"] for r in rows))[:SPONSORS_PER_RUN]
        tickers = {s: await self._company_ticker(s, card) for s in sponsors}
        for r in rows:
            r["ticker"] = tickers.get(r["sponsor"])
        listed = [r for r in rows if r["ticker"]]
        await self._put(wc.TRIALS_KEY, {"at": _now_iso(), "rows": listed}, BIOTECH_TTL)
        logger.info("everyday trials: %d studies, %d with a full due day, %d sponsors, %d trials at listed companies",
                    len(studies), len(rows), len(sponsors), len(listed))

    async def _fda(self) -> None:
        today = datetime.now(timezone.utc).astimezone(NY).date()
        data = await self._fetch(FDA_CALENDAR_URL)
        if not isinstance(data, list):
            raise ValueError("FDA advisory calendar: not a list")
        meetings = await asyncio.to_thread(wc.fda_meetings, data, today, today + timedelta(days=wc.MAX_DAYS))
        card = await self._card_tickers()
        for m in meetings[: wc.FDA_MAX_PAGES]:
            m["companies"] = []
            if not m.get("url"):
                continue
            try:
                html = await self._fetch(m["url"], as_text=True)
                for c in await asyncio.to_thread(wc.fda_agenda, html):
                    m["companies"].append({**c, "ticker": await self._company_ticker(c["company"], card)})
            except Exception as exc:
                swallowed("agent.everyday.fda_page", exc, logger)
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        await self._put(wc.FDA_KEY, {"at": _now_iso(), "rows": meetings}, BIOTECH_TTL)
        logger.info("everyday FDA: %d advisory meetings ahead, %d naming a listed company", len(meetings),
                    sum(1 for m in meetings if any(c.get("ticker") for c in m.get("companies") or [])))

    # ── county jobs ──

    async def county_jobs(self) -> None:
        """BLS LAUS county figures, read again only when BLS has updated its files (checked by Last-Modified)."""
        headers = self._sec_headers()
        today = datetime.now(timezone.utc).astimezone(NY).date()
        files = cj.current_files(today)
        modified: Dict[str, Optional[str]] = {}
        for name in files:
            modified[name] = await self._last_modified(cj.LAUS_BASE + name, headers)
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
        # A file BLS sends without a Last-Modified date is read again on each daily run: None matching None is not "unchanged"
        # (code review, 17 Dec 2026).
        if (all(modified.values()) and await self._get(cj.MODIFIED_KEY) == modified
                and await self.raw.get(cj.JOBS_KEY.format(state="CA"))):
            logger.info("everyday county jobs: BLS files unchanged since the last read; nothing downloaded")
            return
        area = await self._fetch(cj.LAUS_BASE + cj.AREA_FILE, headers=headers, as_text=True)
        names = await asyncio.to_thread(cj.parse_area, area)
        start = cj.keep_from(today)
        data: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for name in files:
            await asyncio.sleep(PUBLIC_PAUSE_SEC)
            blob = await self._download(cj.LAUS_BASE + name, headers, LAUS_MAX_BYTES)
            # Lines are read one at a time from the bytes, so the parse never holds a decoded copy of the whole file.
            part = await asyncio.to_thread(lambda b=blob: cj.parse_data(io.TextIOWrapper(io.BytesIO(b), encoding="utf-8", errors="replace"), start))
            del blob
            for fips, cells in part.items():
                data.setdefault(fips, {}).update(cells)
        tables = await asyncio.to_thread(cj.county_tables, data, names)
        if not tables:
            raise ValueError("BLS LAUS files gave no county figures")
        at = _now_iso()
        for st, table in tables.items():
            await self._put(cj.JOBS_KEY.format(state=st), {"at": at, "files": modified, **table}, JOBS_TTL)
        await self._put(cj.MODIFIED_KEY, modified, JOBS_TTL)
        logger.info("everyday county jobs: %d counties in %d states, latest %s, from %s", sum(len(t["counties"]) for t in tables.values()),
                    len(tables), next(iter(tables.values()))["latest_month"], ", ".join(files))
