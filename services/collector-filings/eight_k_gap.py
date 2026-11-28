"""8-Ks the platform missed (a host that slept through 24-25 Nov 2026), into signal_event_archive only. Used by the collector's own check (K4) and
by scripts/backfill_8k_gap.py.

Never the live events table and never Kafka: the trader's 8-K veto and the filing extractor select by created_at, so a late live row would change a
veto and spend model calls. Rows are built and inserted by the history loader's own code (history.py), stamped at the SEC acceptance time. A filing
already in events or the archive is skipped, so a re-run adds nothing. SEC requests wait for sec_slot() and send SEC_USER_AGENT.

The collector's check reads EDGAR's daily index (one request) for each of the last CHECK_DAYS trading days not yet settled, and runs the backfill
for a day only when under GAP_SHARE of its listed-company 8-Ks are stored: a normal day, where the live feed holds most of them, costs that one
request. A day is looked at until it has been checked or repaired, at most MAX_ATTEMPTS times."""
import asyncio
import logging
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Set

import aiohttp

import history
from shared.utils import edgar_gap as eg
from shared.utils.bar_holes import recent_sessions
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import swallowed
from shared.utils.sec_rate import sec_slot

logger = logging.getLogger("collector.filings.eight_k_gap")

CHECK_DAYS = 3
GAP_SHARE = 0.5
MIN_LISTED = 20            # fewer listed 8-Ks than this is no basis for calling a gap
MAX_ATTEMPTS = 3
MAX_FAILURES = 15          # failed company fetches that end a pass: a refusing service is not asked again
FIRST_DELAY_SEC = 20 * 60
CHECK_EVERY_SEC = 6 * 3600
_STORED_SQL = """
    SELECT filing_data->>'accession_number' AS a FROM events WHERE type = 'filing' AND occurred_at >= $1
    UNION SELECT financial_data->>'accession_number' FROM events WHERE type = 'filing' AND occurred_at >= $1
    UNION SELECT financial_data->>'accession_number' FROM signal_event_archive WHERE type = 'filing' AND occurred_at >= $1
"""


async def _get(session: Any, url: str, headers: Mapping[str, str], as_json: bool) -> Any:
    await sec_slot()
    sent = {k: v for k, v in headers.items() if k.lower() != "host"}
    async with session.get(url, headers=sent, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} for {url}")
        return await (resp.json(content_type=None) if as_json else resp.text())


async def index_for(session: Any, headers: Mapping[str, str], day: date, cik_ticker: Mapping[str, str]) -> Dict[str, Set[str]]:
    """{cik: accessions} of listed companies' 8-Ks in the day's index."""
    found = eg.parse_form_index(await _get(session, eg.daily_index_url(day), headers, as_json=False))
    return {str(int(c)): a for c, a in found.items() if str(int(c)) in cik_ticker}


async def stored_accessions(db: Any, since: datetime) -> Set[str]:
    return {str(r["a"]) for r in await db.query(_STORED_SQL, since - timedelta(days=1)) or [] if r["a"]}


async def fill(session: Any, db: Any, headers: Mapping[str, str], descriptions: Mapping[str, str], cik_ticker: Mapping[str, str],
               wanted: Mapping[str, Set[str]], since: datetime, until: datetime, apply: bool) -> Dict[str, int]:
    """Fetch each company with an unstored 8-K and archive the missing rows."""
    stored = await stored_accessions(db, since)
    todo = {c: a - stored for c, a in wanted.items() if a - stored}
    out = {"listed": sum(len(a) for a in wanted.values()), "companies": len(todo), "rows": 0, "written": 0, "failed": 0}
    for cik, accs in sorted(todo.items()):
        ticker = cik_ticker[cik]
        try:
            data = await _get(session, f"https://data.sec.gov/submissions/CIK{cik.zfill(10)}.json", headers, as_json=True)
            rows = history.eight_k_rows(ticker, data.get("name") or ticker, data, dict(descriptions), since)
            keep = eg.new_rows(rows, wanted=accs, stored=stored, since=since, until=until)
            out["rows"] += len(keep)
            if apply and keep:
                await db.execute_many(history._INSERT_SQL, keep)
                out["written"] += len(keep)
        except Exception as exc:
            out["failed"] += 1
            swallowed("collector_filings.eight_k_gap.company", exc, logger, detail=ticker)
            if out["failed"] >= MAX_FAILURES:
                _collector_metrics("collector-filings").upstream_error("eight_k_gap_stopped")
                break
    return out


def day_window(day: date) -> tuple:
    """Filings in a day's index are accepted from the prior evening to that evening; the window is generous and the index decides."""
    return (datetime.combine(day - timedelta(days=4), time(0), tzinfo=timezone.utc),
            datetime.combine(day + timedelta(days=1), time(5), tzinfo=timezone.utc))


async def check_day(session: Any, db: Any, raw: Any, headers: Mapping[str, str], descriptions: Mapping[str, str],
                    cik_ticker: Mapping[str, str], day: date) -> Optional[Dict[str, Any]]:
    """Look at one day once: None when already settled or parked."""
    done_key, tries_key = f"sentinel:filings:8k_gap:done:{day}", f"sentinel:filings:8k_gap:tries:{day}"
    if await raw.get(done_key) or int(await raw.get(tries_key) or 0) >= MAX_ATTEMPTS:
        return None
    await raw.incr(tries_key)
    await raw.expire(tries_key, 30 * 86400)
    wanted = await index_for(session, headers, day, cik_ticker)
    listed = sum(len(a) for a in wanted.values())
    since, until = day_window(day)
    stored = await stored_accessions(db, since)
    have = sum(len(a & stored) for a in wanted.values())
    if listed < MIN_LISTED or have >= GAP_SHARE * listed:
        await raw.set(done_key, f"no gap: {have}/{listed}", ex=30 * 86400)
        return {"day": day, "gap": False, "stored": have, "listed": listed}
    logger.warning("8-K gap on %s: %d of %d listed-company filings stored; filling the archive.", day, have, listed)
    out = await fill(session, db, headers, descriptions, cik_ticker, wanted, since, until, apply=True)
    if out["failed"] < MAX_FAILURES:
        await raw.set(done_key, f"filled {out['written']}", ex=30 * 86400)
    logger.info("8-K gap on %s: %d rows written, %d companies failed.", day, out["written"], out["failed"])
    return {"day": day, "gap": True, **out}


async def gap_loop(session: Any, db: Any, raw: Any, headers: Mapping[str, str], descriptions: Mapping[str, str],
                   registry: Callable[[], Awaitable[Dict[str, str]]], sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep) -> None:
    await sleep(FIRST_DELAY_SEC)
    while True:
        try:
            cik_ticker = await registry()
            if cik_ticker:
                days: List[date] = recent_sessions(datetime.now(timezone.utc), CHECK_DAYS)
                for day in days:
                    try:
                        await check_day(session, db, raw, headers, descriptions, cik_ticker, day)
                    except Exception as exc:
                        swallowed("collector_filings.eight_k_gap.day", exc, logger, detail=str(day))
        except Exception as exc:
            swallowed("collector_filings.eight_k_gap", exc, logger)
        await sleep(CHECK_EVERY_SEC)
