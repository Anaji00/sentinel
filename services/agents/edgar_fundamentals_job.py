"""
services/agents/edgar_fundamentals_job.py

SEC fundamentals for the model's walk-forward trials (shared/utils/stock_features.TRIAL_REGISTRY). Nothing live reads them.

Two parts:
  * the figures: from the filing-dated company facts the filings collector pulls from SEC companyfacts (services/collector-filings/
    company_facts.py, through sec_slot with SEC_USER_AGENT). Written weekly for companies of $1bn and up on the day; a figure counts from the
    day AFTER its filing date, since a filing can arrive after that day's close.
  * the documents: each large company's latest 10-Q and 10-K, read once, for the Inline XBRL Rule 10b5-1 adoption flag, and the latest 10-K
    also for competitors, suppliers, customers and technologies (shared/utils/schema_peers.py). Paced: BATCH companies every half hour
    through the shared SEC limiter; a document that keeps failing is parked after MAX_ATTEMPTS.

The model reading of a 10-K, stated as the project requires of any model call:
  trigger     the first read of a large company's latest 10-K;
  dedupe, cap once per accession (LLM_DONE_KEY); at most MAX_LLM_PER_HOUR an hour and MAX_LLM_PER_DAY a day, one call a filing, one passage
              block of at most schema_peers.MODEL_PASSAGE_CHARS;
  admission   only when a hosted step has room with HOSTED_RESERVE of every limit left for others: this reading never runs on the local model's
              queue by choice. Without room the filing waits for a later pass; a call that fails is retried on later passes, MAX_ATTEMPTS times;
  consumer    filing_schema, then the trial feature schema_peer_mom_21. Nothing live.

History for the figures is a one-off run (scripts/backfill_trial_features.py) in its own container.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import time
from bisect import bisect_left
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import aiohttp

from services.agents.figure_log import record_figures
from services.agents.customer_links_job import resolve_company
from services.agents.price_features_job import INCREMENTAL_DAYS, RUN_HOUR_UTC, TICKER_CHUNK, Universe, load_universe
from shared.utils import edgar_fundamentals as ef
from shared.utils import filing_extract as fx
from shared.utils.hosted_llm import has_capacity
from shared.utils import schema_peers as sp
from shared.utils.fundamentals_pit import Fact
from shared.utils.market_cap import MODEL_MIN_MARKET_CAP_USD, large_caps
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sec_rate import sec_slot
from shared.utils.untrusted_text import sanitize_lines

logger = logging.getLogger("agent.edgar_fundamentals")

SOURCE = "edgar_fundamentals"
IXBRL_SOURCE = "ixbrl"
MAX_AGE_DAYS = 200               # a figure older than this has missed a quarter's filing
INTERVAL_SEC = 30 * 60
BATCH = 20
DOCS_PER_TICKER = 2              # the latest 10-Q or 10-K filings, plus the latest 10-K if it is not among them
MAX_ATTEMPTS = 3
RECHECK_SEC = 14 * 86400
FIRST_DELAY_SEC = 900
WRITE_BATCH = 5000
DAY_KEY = "sentinel:edgar_fundamentals:day"
DONE_KEY = "sentinel:edgar_fundamentals:docs_done"
FAILED_KEY = "sentinel:edgar_fundamentals:docs_failed"
CHECKED_KEY = "sentinel:edgar_fundamentals:checked:{ticker}"
LLM_DONE_KEY = "sentinel:edgar_fundamentals:llm_done"
LLM_FAILED_KEY = "sentinel:edgar_fundamentals:llm_failed"
LLM_DAY_KEY = "sentinel:edgar_fundamentals:llm_calls:{day}"
MODEL = os.getenv("AGENT_MODEL", "qwen2.5:3b")      # extraction tier; routed to a hosted step by LLM_ROUTES
MAX_LLM_PER_HOUR = 8
MAX_LLM_PER_DAY = 60
HOSTED_RESERVE = 0.5
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{doc}"

_FACTS_SQL = """
    SELECT i.ticker, f.concept, f.period_start, f.period_end, f.value, f.filed, f.accn
    FROM fundamental_facts f JOIN issuer_ticker i ON i.cik = f.cik
    WHERE i.ticker = ANY($1::text[]) AND f.concept = ANY($2::text[]) AND f.unit = 'USD' AND f.filed > $3::date
"""
_SIC_SQL = "SELECT ticker, sic FROM company_profile WHERE sic IS NOT NULL"
_CIK_SQL = "SELECT cik FROM issuer_ticker WHERE ticker = $1 ORDER BY last_filed DESC NULLS LAST LIMIT 1"
_UPSERT = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO UPDATE SET value = EXCLUDED.value, source = EXCLUDED.source
"""
_SCHEMA_UPSERT = """
    INSERT INTO filing_schema (ticker, field, value, filed, accession, method) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING
"""


def known_before(points: Sequence[Tuple[date, float]], day: date) -> Optional[float]:
    """The latest (filed, value) filed before `day`, if no older than MAX_AGE_DAYS and still supported (finite)."""
    k = bisect_left([d for d, _ in points], day) - 1
    if k < 0 or (day - points[k][0]).days > MAX_AGE_DAYS or not math.isfinite(points[k][1]):
        return None
    return points[k][1]


def figure_rows(u: Universe, series: Dict[str, Dict[str, List[Tuple[date, float]]]]) -> List[Tuple[str, date, str, float, str]]:
    """Stored rows for the written sessions. shareholder_yield is the trailing payout over that day's own market value."""
    col = {t: j for j, t in enumerate(u.tickers)}
    out: List[Tuple[str, date, str, float, str]] = []
    for ticker, features in series.items():
        j = col.get(ticker)
        if j is None:
            continue
        for i in u.grid:
            if not u.eligible[i, j]:
                continue
            for name, points in features.items():
                value = known_before(points, u.dates[i])
                if value is None:
                    continue
                if name == "shareholder_payout_ttm":
                    cap_v = float(u.caps[i, j])
                    if not math.isfinite(cap_v) or cap_v <= 0:
                        continue
                    name, value = "shareholder_yield", value / cap_v
                if not math.isfinite(value):
                    continue
                out.append((ticker, u.dates[i], name, round(value, 8), SOURCE))
    return out


def documents_to_read(forms: Sequence[str]) -> List[int]:
    """Indices into a company's recent filings (newest first): the latest DOCS_PER_TICKER 10-Q or 10-K, and the latest 10-K."""
    reports = [i for i, f in enumerate(forms) if f in ("10-K", "10-Q")]
    picked = reports[:DOCS_PER_TICKER]
    annual = next((i for i in reports if forms[i] == "10-K"), None)
    return picked + ([annual] if annual is not None and annual not in picked else [])


class EdgarFundamentalsJob:
    def __init__(self, db: Any, redis: Any):
        self.db = db
        self.redis = redis
        self.raw = getattr(redis, "raw", redis)
        self.llm: Any = None                    # set by run(); without it only the fixed rules read
        self._llm_calls: List[float] = []

    async def run(self) -> None:
        await asyncio.sleep(FIRST_DELAY_SEC)
        agent = os.getenv("SEC_USER_AGENT") or ""
        if not agent:
            dropped("agents.edgar_fundamentals.no_user_agent", "SEC_USER_AGENT is not set: filing documents are not read", logger)
        async with aiohttp.ClientSession() as session:
            from shared.utils.ollama import OllamaClient

            self.llm = OllamaClient(session, model=MODEL, redis_client=self.redis, service_name="edgar_peers")
            while True:
                if agent:
                    try:
                        out = await self.read_documents(session, {"User-Agent": agent})
                        if out["documents"]:
                            logger.info("SEC filing documents: %s", out)
                    except Exception as e:
                        swallowed("agents.edgar_fundamentals.documents", e, logger)
                try:
                    await self._nightly()
                except Exception as e:
                    swallowed("agents.edgar_fundamentals.figures", e, logger)
                await asyncio.sleep(INTERVAL_SEC)

    async def _nightly(self) -> None:
        now = datetime.now(timezone.utc)
        if now.weekday() >= 5 or now.hour < RUN_HOUR_UTC:
            return
        last = await self.raw.get(DAY_KEY)
        if (last.decode() if isinstance(last, bytes) else last) == now.date().isoformat():
            return
        out = await self.write_figures(now.date() - timedelta(days=INCREMENTAL_DAYS))
        await self.raw.set(DAY_KEY, now.date().isoformat())
        logger.info("SEC fundamentals written: %s", out)

    async def write_figures(self, write_from: date, write_to: date = date.max) -> Dict[str, int]:
        u = await load_universe(self.db, write_from, write_to)
        if u is None:
            return {}
        sic = {str(r["ticker"]).upper(): int(r["sic"]) for r in await self.db.query(_SIC_SQL) or []}
        written = 0
        for k in range(0, len(u.tickers), TICKER_CHUNK):
            facts: Dict[str, List[Fact]] = {}
            for r in await self.db.query(_FACTS_SQL, u.tickers[k:k + TICKER_CHUNK], list(ef.FEATURE_TAGS),
                                         u.dates[0] - timedelta(days=900)) or []:
                facts.setdefault(str(r["ticker"]).upper(), []).append(
                    Fact(str(r["concept"]), r["period_start"], r["period_end"], float(r["value"]), r["filed"], str(r["accn"])))
            series = await asyncio.to_thread(lambda: {t: ef.feature_series(own, sic.get(t)) for t, own in facts.items()})
            rows = await asyncio.to_thread(figure_rows, u, series)
            for n in range(0, len(rows), WRITE_BATCH):
                await self.db.execute_many(_UPSERT, rows[n:n + WRITE_BATCH])
            written += len(rows)
        return {"names": len(u.tickers), "sessions": len(u.grid), "rows": written}

    async def _get(self, session: Any, headers: Dict[str, str], url: str, as_json: bool) -> Any:
        await sec_slot()
        async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=90)) as resp:
            if resp.status != 200:
                return None
            return await resp.json(content_type=None) if as_json else await resp.text(errors="replace")

    async def read_documents(self, session: Any, headers: Dict[str, str]) -> Dict[str, int]:
        """One pass over up to BATCH large companies not checked lately."""
        out = {"companies": 0, "documents": 0, "flags": 0, "fields": 0, "model_filings": 0}
        large = await large_caps(self.raw, MODEL_MIN_MARKET_CAP_USD)
        if not large:
            dropped("agents.edgar_fundamentals.no_market_caps", "no market-cap table: no filing documents read this pass", logger)
            return out
        for ticker in sorted(large):
            if out["companies"] >= BATCH:
                break
            key = CHECKED_KEY.format(ticker=ticker)
            if await self.raw.exists(key):
                continue
            out["companies"] += 1
            try:
                if await self._company(session, headers, ticker, out):
                    await self.raw.set(key, "1", ex=RECHECK_SEC)
            except Exception as e:
                swallowed("agents.edgar_fundamentals.company", e, logger, detail=ticker)
        return out

    async def _company(self, session: Any, headers: Dict[str, str], ticker: str, out: Dict[str, int]) -> bool:
        """True when nothing is left to retry for this company."""
        found = await self.db.query(_CIK_SQL, ticker) or []
        if not found:
            return True
        cik = int(found[0]["cik"])
        listing = await self._get(session, headers, SUBMISSIONS_URL.format(cik=cik), as_json=True)
        if listing is None:
            return False
        recent = (listing.get("filings") or {}).get("recent") or {}
        forms = recent.get("form") or []
        complete = True
        for i in documents_to_read(forms):
            accession = str(recent["accessionNumber"][i])
            rules_done = await self.raw.sismember(DONE_KEY, accession)
            model_due = self.llm is not None and forms[i] == "10-K" and not await self.raw.sismember(LLM_DONE_KEY, accession)
            if rules_done and not model_due:
                continue
            if rules_done and not await self._model_room():
                complete = False                       # read again on a later pass, when the model has room
                continue
            html = await self._get(session, headers, DOC_URL.format(cik=cik, acc=accession.replace("-", ""),
                                                                    doc=recent["primaryDocument"][i]), as_json=False)
            if not html:
                if await self.raw.hincrby(FAILED_KEY, accession, 1) >= MAX_ATTEMPTS:
                    await self.raw.sadd(DONE_KEY, accession)
                    dropped("agents.edgar_fundamentals.document_parked", "a filing could not be fetched and is set aside", logger,
                            detail=accession)
                else:
                    complete = False
                continue
            filed = date.fromisoformat(str(recent["filingDate"][i]))
            text = await asyncio.to_thread(fx.text_of, html) if forms[i] == "10-K" else ""
            if not rules_done:
                await self._read(ticker, forms[i], accession, filed, html, text, out)
                await self.raw.sadd(DONE_KEY, accession)
                out["documents"] += 1
            if model_due:
                complete = await self._model_read(ticker, accession, filed, text, out) and complete
        return complete

    async def _model_room(self) -> bool:
        """Whether a model reading may be made now: under both caps, and a hosted step has room to spare."""
        now = time.time()
        self._llm_calls = [t for t in self._llm_calls if now - t < 3600]
        if len(self._llm_calls) >= MAX_LLM_PER_HOUR:
            return False
        used = await self.raw.get(LLM_DAY_KEY.format(day=datetime.now(timezone.utc).date().isoformat()))
        if int(used or 0) >= MAX_LLM_PER_DAY:
            return False
        return await has_capacity(self.raw, MODEL, tokens=3500, reserve=HOSTED_RESERVE, site="edgar_fundamentals_job")

    async def _model_read(self, ticker: str, accession: str, filed: date, text: str, out: Dict[str, int]) -> bool:
        """One model reading of a 10-K's relevant sentences, kept only where grounded. True when nothing is left to do for it."""
        passage = sanitize_lines(await asyncio.to_thread(sp.model_passages, text))
        if not passage:
            await self.raw.sadd(LLM_DONE_KEY, accession)
            return True
        if not await self._model_room():
            return False
        self._llm_calls.append(time.time())
        day_key = LLM_DAY_KEY.format(day=datetime.now(timezone.utc).date().isoformat())
        await self.raw.incr(day_key)
        await self.raw.expire(day_key, 2 * 86400)
        try:
            got = await self.llm.infer(sp.EXTRACT_SYSTEM, passage, schema=sp.PeerFields, temperature=0.0, model=MODEL, num_predict=900)
            await record_figures(self.db, "edgar_fundamentals_job", got, passage, accession)
            kept = sp.grounded_fields(got, passage)
        except Exception as exc:
            swallowed("agents.edgar_fundamentals.model_read", exc, logger, detail=accession)
            if await self.raw.hincrby(LLM_FAILED_KEY, accession, 1) >= MAX_ATTEMPTS:
                await self.raw.sadd(LLM_DONE_KEY, accession)
                dropped("agents.edgar_fundamentals.model_read_parked", "a filing's model reading failed and is set aside", logger, detail=accession)
                return True
            return False
        rows = [(ticker, "technology", t, filed, accession, "model") for t in kept["technology"]]
        for field in ("competitor", "supplier", "customer"):
            found = set()
            for name in kept[field]:
                hit = await resolve_company(self.raw, name)
                if hit and hit != ticker:
                    found.add(hit)
            rows += [(ticker, field, t, filed, accession, "model") for t in sorted(found)]
        if rows:
            await self.db.execute_many(_SCHEMA_UPSERT, rows)
            out["fields"] += len(rows)
        await self.raw.sadd(LLM_DONE_KEY, accession)
        out["model_filings"] += 1
        return True

    async def _read(self, ticker: str, form: str, accession: str, filed: date, html: str, text: str, out: Dict[str, int]) -> None:
        flag = await asyncio.to_thread(ef.rule_10b5_1_adoption, html)
        if flag is not None:
            # Dated the day after filing, as the figures are: a filing can arrive after that day's close.
            await self.db.execute(_UPSERT, ticker, filed + timedelta(days=1), "ixbrl_10b5_1_adoption", 1.0 if flag else 0.0, IXBRL_SOURCE)
            out["flags"] += 1
        if form != "10-K":
            return
        rows = [(ticker, "technology", name, filed, accession, "rules") for name in await asyncio.to_thread(sp.technologies, text)]
        competitors = set()
        for name in await asyncio.to_thread(sp.competitor_names, text):
            hit = await resolve_company(self.raw, name)
            if hit and hit != ticker:
                competitors.add(hit)
        rows += [(ticker, "competitor", name, filed, accession, "rules") for name in sorted(competitors)]
        if rows:
            await self.db.execute_many(_SCHEMA_UPSERT, rows)
            out["fields"] += len(rows)


__all__ = ["EdgarFundamentalsJob", "documents_to_read", "figure_rows", "known_before"]
