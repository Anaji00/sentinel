"""
services/agents/filing_extractor.py

Reads new 8-K earnings releases and equity-sale filings for ranked stocks and
writes what they state as events (shared/utils/filing_extract.py): guidance
raised, lowered, maintained or initiated (the local model, only on passages
that mention guidance), and an equity sale's size against market value
(pattern, no model). The events carry the tags the guidance and offering
families read, so the reaction study measures them from here on.

Paced: at most MAX_LLM_PER_HOUR model calls, since this host affords about
twenty an hour across every agent, and each filing is read once.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from services.agents.figure_log import record_figures
from shared.utils import filing_extract as fx
from shared.utils.event_links import sec_link
from shared.utils.form4 import index_json_url
from shared.utils.inference_budget import InferenceBudget
from shared.utils.ollama import DEFAULT_MODEL, LocalModelOff
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.quote_cache import parse_quote, quote_key
from shared.utils.sec_rate import sec_slot
from shared.utils.signal_store import factor_scores_key
from shared.utils.subject_tagging import with_subjects
from shared.utils.untrusted_text import sanitize_lines

logger = logging.getLogger("agent.filing_extractor")

INTERVAL_SEC = 20 * 60
FIRST_RUN_DELAY_SEC = 300
MAX_LLM_PER_HOUR = 6
DONE_KEY = "sentinel:filing_extract:done"
DONE_TTL_SEC = 14 * 86400
TRIES_KEY = "sentinel:filing_extract:tries"
MAX_ATTEMPTS = 2                 # failed reads before a filing is parked
SEC_HEADERS = {"User-Agent": os.getenv("SEC_USER_AGENT", "Sentinel-Intelligence-Platform/1.0 research@sentinel.local")}
MARKETCAP_KEY = "sentinel:marketcap:usd:{ticker}"

_FILINGS_SQL = """
    SELECT event_id::text AS event_id, created_at, financial_data->>'ticker' AS fd_ticker, filing_data
    FROM events
    WHERE type = 'filing' AND created_at > NOW() - INTERVAL '2 days' AND summary LIKE 'Material 8-K Event%'
      AND (summary LIKE '%2.02:%' OR summary LIKE '%3.02:%') AND headline NOT LIKE '%8-K/A%'
    ORDER BY created_at
"""
_STORED_RANKED_SQL = """
    SELECT ticker FROM factor_scores_daily WHERE horizon = 'monthly'
      AND as_of = (SELECT max(as_of) FROM factor_scores_daily WHERE horizon = 'monthly')
"""
# The press release the filings collector already read (services/collector-filings/eight_k_text.py), when it was kept whole.
_STORED_RELEASE_SQL = """
    SELECT release_text FROM eight_k_filings
    WHERE accession = $1 AND text_status = 'stored' AND release_text IS NOT NULL AND release_truncated IS FALSE
"""
GUIDANCE_FEATURE = "ev_guidance"
_UPSERT_FEATURE = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO UPDATE SET value = EXCLUDED.value, source = EXCLUDED.source
"""
# Subject type, `subject:` tags and the filing's link (17 Dec 2026, N11 and N12): this writer skips enrichment, so its rows had
# a ticker and an accession but no subject and no link.
_EVENTS_SQL = """
    INSERT INTO events (event_id, type, source, occurred_at, collected_at, created_at, headline, summary, tags,
                        primary_entity_id, primary_entity_type, financial_data, anomaly_score, region, url)
    VALUES ($1::uuid, 'filing', $2, $3, NOW(), $3, $4, $5, $6, $7, 'instrument', $8::jsonb, $9, 'US', $10)
    ON CONFLICT DO NOTHING
"""


class FilingExtractor:
    def __init__(self, db: Any, redis: Any):
        self.db = db
        self._redis = redis
        self.raw = getattr(redis, "raw", redis)
        self._llm_calls: List[float] = []
        self._budget: Optional[InferenceBudget] = (
            InferenceBudget(redis, model=DEFAULT_MODEL, owner="filing_extractor") if redis is not None else None
        )

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        async with aiohttp.ClientSession() as session:
            from shared.utils.ollama import OllamaClient
            # With Redis, so a hosted read is counted against the quota every service shares and not only in this process.
            llm = OllamaClient(session, redis_client=self._redis, service_name="filing_extractor")
            while True:
                try:
                    out = await self.run_once(session, llm)
                    if out.get("written"):
                        logger.info("Filing extraction: %s", out)
                except Exception as exc:
                    logger.error("Filing extraction failed: %s", exc, exc_info=True)
                await asyncio.sleep(INTERVAL_SEC)

    def _llm_budget(self) -> bool:
        now = time.time()
        self._llm_calls = [t for t in self._llm_calls if now - t < 3600]
        return len(self._llm_calls) < MAX_LLM_PER_HOUR

    async def _ranked(self) -> set:
        blob = await self.raw.get(factor_scores_key("monthly"))
        try:
            live = set(json.loads(blob)) if blob else set()
        except (ValueError, TypeError):
            live = set()
        # The stored ranking when the live key is absent. An empty set read as
        # "no filter" in run_once, so every filing qualified while the key was
        # missing; the analyst and researcher already fall back this way.
        return live or {str(r["ticker"]) for r in await self.db.query(_STORED_RANKED_SQL) or []}

    async def _documents(self, session: aiohttp.ClientSession, index_link: str) -> List[Dict[str, str]]:
        url = index_json_url(index_link)
        if not url:
            return []
        await sec_slot()
        async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status != 200:
                return []
            listing = await resp.json(content_type=None)
        base = url.rsplit("/", 1)[0]
        items = ((listing or {}).get("directory") or {}).get("item") or []
        return [{"name": str(i.get("name")), "url": f"{base}/{i.get('name')}"} for i in items
                if str(i.get("name", "")).lower().endswith((".htm", ".html", ".txt"))]

    async def _text(self, session: aiohttp.ClientSession, url: str) -> str:
        await sec_slot()
        async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            return fx.text_of(await resp.text(errors="replace")) if resp.status == 200 else ""

    async def _stored_release(self, acc: str) -> Optional[str]:
        """The release's text when the collector stored all of it: the same reading of the same document, without two SEC requests."""
        try:
            rows = await self.db.query(_STORED_RELEASE_SQL, acc) or []
        except Exception as exc:
            swallowed("agents.filing_extractor.stored_release", exc, logger)
            return None
        return (rows[0].get("release_text") or None) if rows else None

    async def run_once(self, session: aiohttp.ClientSession, llm: Any) -> Dict[str, int]:
        ranked = await self._ranked()
        if not ranked:
            dropped("agents.filing_extractor.no_ranked_universe", "ranked universe empty; skipping filing extraction", logger)
            return {"filings": 0, "written": 0}
        written = seen = 0
        for r in await self.db.query(_FILINGS_SQL) or []:
            fd = r.get("filing_data")
            fd = json.loads(fd) if isinstance(fd, str) else (fd or {})
            ticker = str(fd.get("ticker") or r.get("fd_ticker") or "").upper()
            acc = str(fd.get("accession_number") or "")
            if not ticker or not acc or ticker not in ranked:
                continue
            if await self.raw.sismember(DONE_KEY, acc):
                continue
            seen += 1
            # One filing's failure is that filing's, not the run's. It raised
            # out of the loop before being marked done, so the same timed-out
            # filing was retried every pass and the filings behind it never ran.
            try:
                done, out = await self._read(session, llm, fd, ticker, acc)
            except LocalModelOff as exc:
                # No hosted model had room and there is no local one (LOCAL_LLM=0). Not the filing's fault: a later pass reads it.
                swallowed("agents.filing_extractor.model_unavailable", exc, logger)
                continue
            except Exception as exc:
                await self._failed(acc, exc)
                continue
            if not done:
                continue
            await self.raw.sadd(DONE_KEY, acc)
            await self.raw.expire(DONE_KEY, DONE_TTL_SEC)
            if out is None:
                continue
            also = out.pop("also", None)
            await self._write(r, ticker, acc, out)
            written += 1
            if also is not None:
                await self._write(r, ticker, acc, also)
                written += 1
        return {"filings": seen, "written": written}

    async def _read(self, session: aiohttp.ClientSession, llm: Any, fd: Dict[str, Any], ticker: str,
                    acc: str) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """(done, extract): done is False when the filing should be read on a
        later pass (no documents listed yet, or over the model budget)."""
        items = set(fd.get("items") or [])
        stored = await self._stored_release(acc) if "2.02" in items and "3.02" not in items else None
        docs = [] if stored else await self._documents(session, str(fd.get("primary_doc_url") or ""))
        if not docs and not stored:
            return False, None
        out: Optional[Dict[str, Any]] = None
        urls = {d["name"]: d["url"] for d in docs}
        picked = fx.pick_documents(list(urls), acc)
        if "2.02" in items:
            exhibit = urls.get(picked["release"] or "")
            release = stored or (await self._text(session, exhibit) if exhibit else "")
            passage = sanitize_lines(fx.guidance_passages(release)) if release else ""
            clear = fx.clear_direction(passage) if passage else None
            if not passage:
                out = {"kind": "guidance", "direction": "none", "evidence": ""}
            elif clear:
                # Said outright ("raises full-year guidance"): read by pattern, no model call.
                out = {"kind": "guidance", "direction": clear[0], "evidence": clear[1][:300], "method": "pattern"}
            elif self._llm_budget():
                if self._budget is not None and not await self._budget.try_acquire(score=0.8, domain="tradfi"):
                    return False, None
                self._llm_calls.append(time.time())
                try:
                    got = await llm.infer(fx.GUIDANCE_SYSTEM, passage, fx.Guidance, temperature=0.0)
                    await record_figures(self.db, "filing_extractor", got, passage, acc)
                finally:
                    if self._budget is not None:
                        await self._budget.finish()
                if not fx.grounded(got, passage):
                    # A guidance change the release does not say is not recorded as one.
                    dropped("agents.filing_extractor.ungrounded", "guidance quote not in the release", logger,
                            detail=got.direction)
                    got = fx.Guidance(evidence="", direction="none")
                direction = got.direction
                if not fx.direction_supported(direction, got.evidence):
                    # Guidance given, no change in the words: recorded as stated.
                    dropped("agents.filing_extractor.unsupported_change", "a raise or cut the quote does not state",
                            logger, detail=direction)
                    direction = "stated"
                out = {"kind": "guidance", "direction": direction, "evidence": got.evidence[:300], "method": "model"}
            else:
                return False, None                    # over budget: read next pass
            # The size of a raise or cut, when the sentence gives the new and prior figures.
            if out["direction"] in ("raised", "lowered"):
                out["change_pct"] = fx.change_pct(out["evidence"])
        if "3.02" in items:      # not "elif": one filing can report earnings and a share sale, and only the earnings were read
            main = urls.get(picked["body"] or "")
            shares = fx.offered_shares(await self._text(session, main)) if main else None
            price = parse_quote(await self.raw.get(quote_key(ticker)))
            cap_raw = await self.raw.get(MARKETCAP_KEY.format(ticker=ticker))
            cap: Optional[float] = None
            if cap_raw:
                try:
                    c_val = float(cap_raw.decode() if isinstance(cap_raw, bytes) else cap_raw)
                    if __import__("math").isfinite(c_val) and c_val > 0:
                        cap = c_val
                except (TypeError, ValueError):
                    cap = None
            offering = {"kind": "offering", "shares": shares, "tags": fx.offering_tags(shares, price, cap)}
            if out is None:
                out = offering
            else:
                out["also"] = offering
        return True, out

    async def _failed(self, acc: str, exc: Exception) -> None:
        """Count a failed read; after MAX_ATTEMPTS the filing is parked (marked
        done, and counted) so it cannot hold the queue."""
        tries = int(await self.raw.hincrby(TRIES_KEY, acc, 1))
        await self.raw.expire(TRIES_KEY, DONE_TTL_SEC)
        if tries < MAX_ATTEMPTS:
            swallowed("agents.filing_extractor.read", exc, logger)
            return
        await self.raw.sadd(DONE_KEY, acc)
        await self.raw.expire(DONE_KEY, DONE_TTL_SEC)
        dropped("agents.filing_extractor.parked", "filing failed MAX_ATTEMPTS reads and was marked done", logger,
                detail=f"{acc} after {tries}: {exc}"[:300])

    async def _write(self, r: Dict[str, Any], ticker: str, acc: str, out: Dict[str, Any]) -> None:
        if out["kind"] == "guidance":
            tags = ["filing_extract", f"guidance_{out['direction']}", f"exposes:{ticker}"]
            headline = f"{ticker} earnings release: guidance {out['direction']}"
            summary = out["evidence"] or "No forward guidance in the release."
        else:
            tags = ["filing_extract", "equity_offering", *out["tags"], f"exposes:{ticker}"]
            headline = f"{ticker} unregistered equity sale: {out['shares'] or 'unstated'} shares"
            summary = "Size against market value: " + (out["tags"][0].replace("offering_", "") if out["tags"] else "unknown")
        # Stamped when read, not when the filing arrived: the label did not
        # exist before this moment, and the study measures from when it did.
        created = datetime.now(timezone.utc)
        eid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"filing-extract:{acc}:{out['kind']}"))
        fd = r.get("filing_data")
        fd = json.loads(fd) if isinstance(fd, str) else (fd or {})
        try:
            await self.db.execute(_EVENTS_SQL, eid, fx.EXTRACT_SOURCE, created,
                                  headline, summary, with_subjects("filing", tags, {}), ticker,
                                  {"ticker": ticker, "accession": acc, **{k: v for k, v in out.items() if k != "tags"}},
                                  0.6 if out.get("direction") in ("raised", "lowered") or "offering_large" in tags else 0.3,
                                  sec_link(fd.get("primary_doc_url")))
        except Exception as exc:
            swallowed("agents.filing_extractor.write", exc, logger)
        # A raise or a cut as a trial feature for the researcher's screen: its
        # size when the release gives the figures, else +1 / -1.
        if out["kind"] == "guidance" and out.get("direction") in ("raised", "lowered"):
            sign = 1.0 if out["direction"] == "raised" else -1.0
            value = out.get("change_pct") if out.get("change_pct") is not None else sign
            try:
                await self.db.execute(_UPSERT_FEATURE, ticker, created.date(), GUIDANCE_FEATURE, float(value),
                                      fx.EXTRACT_SOURCE)
            except Exception as exc:
                swallowed("agents.filing_extractor.feature", exc, logger)


__all__ = ["FilingExtractor"]
