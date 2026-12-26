"""
services/collector-filings/main.py

SEC EDGAR CORPORATE FILINGS & 13F COLLECTOR
===========================================
Polls real-time SEC EDGAR disclosures for equities on the active watchlist
and prominent institutional asset managers:
- 8-K: Material Corporate Disclosures (M&A, Executive departures, Contract entries)
- 13F-HR: Institutional Portfolio Holdings & QoQ Position Changes
- S-1 / 424B: Offerings, Dilution, and Prospectuses
- 10-K / 10-Q: Annual and Quarterly Financial Statements

Publishes structured RawEvents to `Topics.RAW_FILINGS` (`events.raw.filings`).
Maintains a 15-second universal heartbeat for system health monitoring.
"""

import asyncio
import json
import logging

from shared.utils import collection_switches, filing_time
from shared.utils.filings_keys import PROMINENT_CIKS_KEY
from shared.utils.filing_forms import value_tags
from shared.utils.publish_once import PublishLedger
from shared.utils.sec_rate import sec_slot
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, Any

import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.logging import setup_sentinel_logging
logger = setup_sentinel_logging("collector.filings", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.db import get_redis
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.adaptive_poll import AdaptivePoll
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.tasks import safe_create_task
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.entity_resolution import seed_aliases
from shared.utils.watchlists import WATCHED_EQUITIES_KEY

try:
    from thirteen_f import (
        PROMINENT_FILERS,
        fetch_live_13f_from_edgar,
        generate_curated_seed_13f,
        ThirteenFPortfolioReport,
    )
except (ImportError, ModuleNotFoundError):
    import importlib.util
    tf_path = Path(__file__).resolve().parent / "thirteen_f.py"
    spec_tf = importlib.util.spec_from_file_location("thirteen_f", tf_path)
    thirteen_f_mod = importlib.util.module_from_spec(spec_tf)
    spec_tf.loader.exec_module(thirteen_f_mod)
    PROMINENT_FILERS = thirteen_f_mod.PROMINENT_FILERS
    fetch_live_13f_from_edgar = thirteen_f_mod.fetch_live_13f_from_edgar
    generate_curated_seed_13f = thirteen_f_mod.generate_curated_seed_13f
    ThirteenFPortfolioReport = thirteen_f_mod.ThirteenFPortfolioReport

try:
    from thirteen_f import resolve_ticker_dynamically, load_sec_company_tickers
except (ImportError, ModuleNotFoundError):
    resolve_ticker_dynamically = thirteen_f_mod.resolve_ticker_dynamically
    load_sec_company_tickers = thirteen_f_mod.load_sec_company_tickers

try:
    from edgar_firehose import poll_edgar_firehose
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    _fh_path = Path(__file__).resolve().parent / "edgar_firehose.py"
    _fh_spec = _ilu.spec_from_file_location("edgar_firehose", _fh_path)
    _fh_mod = _ilu.module_from_spec(_fh_spec)
    _fh_spec.loader.exec_module(_fh_mod)
    poll_edgar_firehose = _fh_mod.poll_edgar_firehose

try:
    import catalysts
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _cat_spec = _ilu.spec_from_file_location(
        "catalysts", Path(__file__).resolve().parent / "catalysts.py"
    )
    catalysts = _ilu.module_from_spec(_cat_spec)
    _sys.modules["catalysts"] = catalysts
    _cat_spec.loader.exec_module(catalysts)

try:
    import history
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _hist_spec = _ilu.spec_from_file_location(
        "history", Path(__file__).resolve().parent / "history.py"
    )
    history = _ilu.module_from_spec(_hist_spec)
    _sys.modules["history"] = history
    _hist_spec.loader.exec_module(history)

try:
    import short_interest
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _si_spec = _ilu.spec_from_file_location(
        "short_interest", Path(__file__).resolve().parent / "short_interest.py"
    )
    short_interest = _ilu.module_from_spec(_si_spec)
    _sys.modules["short_interest"] = short_interest
    _si_spec.loader.exec_module(short_interest)

try:
    import fundamentals
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _fund_spec = _ilu.spec_from_file_location(
        "fundamentals", Path(__file__).resolve().parent / "fundamentals.py"
    )
    fundamentals = _ilu.module_from_spec(_fund_spec)
    _sys.modules["fundamentals"] = fundamentals
    _fund_spec.loader.exec_module(fundamentals)

try:
    import company_facts
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _cf_spec = _ilu.spec_from_file_location(
        "company_facts", Path(__file__).resolve().parent / "company_facts.py"
    )
    company_facts = _ilu.module_from_spec(_cf_spec)
    _sys.modules["company_facts"] = company_facts
    _cf_spec.loader.exec_module(company_facts)

try:
    import ownership
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _own_spec = _ilu.spec_from_file_location(
        "ownership", Path(__file__).resolve().parent / "ownership.py"
    )
    ownership = _ilu.module_from_spec(_own_spec)
    _sys.modules["ownership"] = ownership
    _own_spec.loader.exec_module(ownership)

try:
    import beneficial
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _ben_spec = _ilu.spec_from_file_location(
        "beneficial", Path(__file__).resolve().parent / "beneficial.py"
    )
    beneficial = _ilu.module_from_spec(_ben_spec)
    _sys.modules["beneficial"] = beneficial
    _ben_spec.loader.exec_module(beneficial)

try:
    import contracts
except (ImportError, ModuleNotFoundError):
    import importlib.util as _ilu
    import sys as _sys
    _con_spec = _ilu.spec_from_file_location(
        "contracts", Path(__file__).resolve().parent / "contracts.py"
    )
    contracts = _ilu.module_from_spec(_con_spec)
    _sys.modules["contracts"] = contracts
    _con_spec.loader.exec_module(contracts)


def _cik_ticker(cik: str) -> Optional[str]:
    """A CIK to its ticker through the full SEC registry the 13F path loads --
    the Redis map holds only the watchlist's forty."""
    registry = resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}
    try:
        return registry.get(str(int(cik)))
    except (TypeError, ValueError):
        return None

# SEC fair-access requires a User-Agent that identifies the requester with a
# contact address they actually read. research@sentinel.local is not
# deliverable, and EDGAR blocks by IP for repeated anonymous traffic -- so this
# is configurable, and says so when it is still the placeholder.
SEC_USER_AGENT = os.getenv(
    "SEC_USER_AGENT", "Sentinel-Intelligence-Platform/1.0 research@sentinel.local"
)
SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
}

POLL_INTERVAL_SEC = 90

# One per process, shared with the firehose poller so the two cannot send one accession at the same time.
_publishes = PublishLedger()

# Paces the EDGAR loop on what it actually produces. See the note at the sleep.
_poll_pacer = AdaptivePoll(base_seconds=POLL_INTERVAL_SEC)

# Beyond this, a 13F cannot be the current one.
#
# Form 13F is due 45 days after the quarter it covers, so at any moment the
# newest filing in existence is at most a quarter plus that filing window old.
# Two quarters of slack absorbs late filers and amended reports; past it, the
# filing is not late, the filer has stopped.
MAX_13F_AGE_DAYS = 225


def _report_age_days(report_period: str):
    """Days since the quarter a filing covers, or None if the period is unparseable.

    Unparseable returns None rather than a large number: an unreadable period
    is a reason to look, not a reason to silently drop a live filing.
    """
    if not report_period:
        return None
    text = str(report_period).strip()
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y-%m"):
        try:
            when = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - when).days
        except ValueError:
            continue
    return None



# Standard fallback mapping for top watchable equities
BASE_CIK_MAP = {
    "AAPL": "0000320193",
    "MSFT": "0000789019",
    "NVDA": "0001045810",
    "AMZN": "0001018724",
    "GOOGL": "0001652044",
    "META": "0001326801",
    "TSLA": "0001318605",
    "AVGO": "0001730168",
    "AMD": "0000002488",
    "INTC": "0000050863",
    "QCOM": "0000804328",
    "TSM": "0001046179",
    "ASML": "0000937966",
    "XOM": "0000034088",
    "CVX": "0000093410",
    "JPM": "0000019617",
    "BAC": "0000070858",
    "GS": "0000886982",
    "MS": "0000895421",
    "PLTR": "0001321655",
}

# 8-K Form Item Code Descriptions
ITEM_DESCRIPTIONS = {
    "1.01": "Entry into a Material Definitive Agreement",
    "1.02": "Termination of a Material Definitive Agreement",
    "1.03": "Bankruptcy or Receivership",
    "2.01": "Completion of Acquisition or Disposition of Assets",
    "2.02": "Results of Operations and Financial Condition (Earnings)",
    "2.03": "Creation of a Direct Financial Obligation",
    "3.01": "Notice of Delisting or Failure to Satisfy Listing Rule",
    "3.02": "Unregistered Sales of Equity Securities (Dilution)",
    "4.01": "Changes in Registrant's Certifying Accountant",
    "5.01": "Changes in Control of Registrant",
    "5.02": "Departure of Directors or Principal Officers; Election of Directors",
    "5.03": "Amendments to Articles of Incorporation or Bylaws",
    "7.01": "Regulation FD Disclosure",
    "8.01": "Other Events (Material Corporate Disclosure)",
    "1.05": "Material Cybersecurity Incident",
    "2.04": "Triggering Events Accelerating a Direct Financial Obligation",
    "2.05": "Costs Associated with Exit or Disposal Activities",
    "2.06": "Material Impairments",
    "3.03": "Material Modification to Rights of Security Holders",
    "4.02": "Non-Reliance on Previously Issued Financial Statements",
    "5.07": "Submission of Matters to a Vote of Security Holders",
    "9.01": "Financial Statements and Exhibits",
}


class FilingDeduplicator:
    def __init__(self, redis_client):
        self.redis = redis_client
        self.key = "sentinel:seen:filings"

    async def is_seen(self, accession_number: str) -> bool:
        if not self.redis:
            return False
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            score = await raw_redis.zscore(self.key, accession_number)
            return score is not None
        except Exception as exc:
            # Unknown is not new: every poll of an outage used to publish the whole page again. Nothing is marked, so the next poll asks again.
            swallowed("collector_filings.seen_unreadable", exc, logger)
            return True

    async def mark_seen(self, accession_number: str):
        if not self.redis:
            return
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            now = time.time()
            pipe = raw_redis.pipeline()
            pipe.zadd(self.key, {accession_number: now})
            cutoff = now - (30 * 86400)
            pipe.zremrangebyscore(self.key, 0, cutoff)
            await pipe.execute()
        except Exception as e:
            logger.debug(f"Filing dedup error: {e}")


# CIK -> ticker. The forward map exists because this collector starts from a
# ticker; the Form 4 enricher starts from an EDGAR title, gets a CIK out of it,
# and had nothing to resolve it with -- which is why it fell through to matching
# the parenthesised role label and filed 497 events under CHUCK, FILER, ISSUER,
# REPORTING and SUBJECT.
CIK_TO_TICKER_KEY = "sentinel:sec:ticker_by_cik"


async def _remember_cik(redis_client, ticker: str, cik: str) -> None:
    """Record both directions of a resolution, so either end can start."""
    if not (redis_client and ticker and cik):
        return
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        t = ticker.upper().strip()
        c = str(cik).strip()
        await raw_redis.hset("sentinel:sec:cik_map", t, c)
        # Both the padded and unpadded forms, because EDGAR prints the padded
        # one in titles and the API takes either.
        await raw_redis.hset(CIK_TO_TICKER_KEY, c.lstrip("0") or "0", t)
        await raw_redis.hset(CIK_TO_TICKER_KEY, c.zfill(10), t)
    except Exception as e:
        logger.debug(f"CIK map write skipped for {ticker}: {e}")


async def get_cik_for_ticker(ticker: str, redis_client) -> Optional[str]:
    """Resolves ticker to SEC CIK with Redis caching."""
    t_clean = ticker.upper().strip()
    if t_clean in BASE_CIK_MAP:
        # The hardcoded table is the seed for the reverse map: it is the only
        # resolution available before the first poll completes.
        await _remember_cik(redis_client, t_clean, BASE_CIK_MAP[t_clean])
        return BASE_CIK_MAP[t_clean]

    if redis_client:
        try:
            raw_redis = getattr(redis_client, "raw", redis_client)
            cached_cik = await raw_redis.hget("sentinel:sec:cik_map", t_clean)
            if cached_cik:
                cik = cached_cik.decode("utf-8") if isinstance(cached_cik, bytes) else str(cached_cik)
                await _remember_cik(redis_client, t_clean, cik)
                return cik
        except Exception as _exc:
            swallowed("collector_filings.get_cik_for_ticker", _exc)

    return None


async def poll_company_filings(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: FilingDeduplicator,
    ticker: str,
    cik: str,
) -> int:
    """Polls recent SEC EDGAR submissions for a specific CIK."""
    cik_padded = cik.zfill(10)
    url = f"https://data.sec.gov/submissions/CIK{cik_padded}.json"
    new_count = 0

    await sec_slot()
    try:
        async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                return 0
            data = await resp.json()

        company_name = data.get("name", ticker)
        recent = data.get("filings", {}).get("recent", {})
        forms = recent.get("form", [])
        accessions = recent.get("accessionNumber", [])
        filing_dates = recent.get("filingDate", [])
        report_dates = recent.get("reportDate", [])
        primary_docs = recent.get("primaryDocument", [])
        items_list = recent.get("items", [])
        accepted_list = recent.get("acceptanceDateTime", [])

        # Evaluate last 15 filings
        # The latest fifteen filings that are not 424B2, rather than the latest
        # fifteen. GS and MS file dozens of structured-note supplements a day,
        # so a raw window of fifteen could hold nothing else and push an 8-K
        # out unread.
        considered = 0
        for i in range(len(forms)):
            if considered >= 15:
                break
            form = forms[i]
            if str(form).startswith("424B2"):
                continue
            considered += 1
            acc_num = accessions[i]
            if not acc_num or await dedup.is_seen(acc_num):
                continue

            # We focus on 8-K, 10-K, 10-Q, S-1, S-3, 424B, 13F
            # 424B2 is out: pricing supplements, overwhelmingly banks'
            # structured notes -- 765 of 1,189 filings in a measured week, every
            # one scored a flat 0.2. 424B3 (merger prospectuses), 424B4 (IPOs)
            # and 424B5 (shelf takedowns, often equity) stay.
            if form.startswith("424B2"):
                continue
            if not (form.startswith("8-K") or form.startswith("10-") or form.startswith("S-") or "424B" in form or "13F" in form):
                continue

            # A company's last fifteen filings can reach back months, and the seen-list forgets after thirty days. Published now, an old 8-K
            # looked new to the trader's veto, which selects by row creation time. The history loader stores old filings; this feed does not.
            accepted_raw = accepted_list[i] if i < len(accepted_list) else None
            now = datetime.now(timezone.utc)
            if filing_time.is_stale(accepted_raw, filing_dates[i] if i < len(filing_dates) else None, now):
                _collector_metrics("collector-filings").rejected("stale_filing")
                dropped("collector_filings.stale_filing", "a filing older than the live window was not published", logger, detail=acc_num)
                await dedup.mark_seen(acc_num)      # so it is counted once, not on every pass
                continue

            try:
                f_date = filing_dates[i] if i < len(filing_dates) else datetime.now(timezone.utc).strftime("%Y-%m-%d")
                r_date = report_dates[i] if i < len(report_dates) else f_date
                p_doc = primary_docs[i] if i < len(primary_docs) else ""
                raw_items = items_list[i] if i < len(items_list) else ""
            
                # Format primary document link
                acc_no_hyphen = acc_num.replace("-", "")
                doc_url = f"https://www.sec.gov/ix?doc=/Archives/edgar/data/{int(cik)}/{acc_no_hyphen}/{p_doc}" if p_doc else f"https://www.sec.gov/edgar/browse/?CIK={cik}"

                is_8k = form.startswith("8-K")
                parsed_items = [item.strip() for item in str(raw_items).split(",") if item.strip()]
                item_labels = [f"{it}: {ITEM_DESCRIPTIONS.get(it, 'Corporate Disclosure')}" for it in parsed_items]

                title = f"SEC Filing: {company_name} ({ticker}) filed Form {form}"
                if is_8k and item_labels:
                    summary = f"Material 8-K Event for {ticker}: {'; '.join(item_labels)}. Filed on {f_date}."
                else:
                    summary = f"Periodic SEC filing Form {form} for {company_name} ({ticker}) on {f_date}."

                # The SEC's acceptance time, so latency is measurable and a filing collected late does not look new.
                stamped_at, used_acceptance = filing_time.occurred_at(accepted_raw, now)
                event = RawEvent(
                    source="sec_edgar",
                    occurred_at=stamped_at,
                    raw_payload={
                        "acceptance_time": accepted_raw if used_acceptance else None,
                        "time_basis": "source" if used_acceptance else "observed",
                        "ticker": ticker,
                        "cik": cik,
                        "company_name": company_name,
                        "form_type": form,
                        "filing_date": f_date,
                        "report_date": r_date,
                        "accession_number": acc_num,
                        "items": parsed_items,
                        "item_descriptions": item_labels,
                        "primary_doc_url": doc_url,
                        "is_material_8k": is_8k,
                        "source_type": "primary_filing",
                        "reliability": 0.99,
                        "title": title,
                        "summary": summary,
                        "tags": ["filing", "sec_edgar", f"form:{form}", f"ticker:{ticker}", f"cik:{cik}", *value_tags(form)],
                    }
                )
            except Exception as e:
                if _publishes.build_failed(acc_num, "collector_filings.build", e, logger):
                    await dedup.mark_seen(acc_num)
                continue

            # Marked only after the broker has it (shared/utils/publish_once.py): a failed send is retried on the next pass.
            if await _publishes.publish(
                    acc_num, lambda: producer.send(Topics.RAW_FILINGS, event.model_dump(), key=ticker),
                    lambda: dedup.is_seen(acc_num), lambda: dedup.mark_seen(acc_num), "collector_filings.publish", logger):
                _collector_metrics("collector-filings").ingested()
                new_count += 1

    except Exception as e:
        swallowed("collector_filings.company_poll", e, logger, detail=ticker)

    return new_count


async def seed_prominent_13f_reports(session: aiohttp.ClientSession, producer: SentinelProducer, redis_client: Any):
    """
    Dynamically fetches and parses official SEC EDGAR 13F-HR filings for prominent institutional managers.
    Stores verified live holdings in Redis and emits events to Topics.RAW_FILINGS.
    """
    if not redis_client:
        return

    raw_redis = getattr(redis_client, "raw", redis_client)
    for cik, meta in PROMINENT_FILERS.items():
        try:
            report = None
            if session:
                report = await fetch_live_13f_from_edgar(session, cik, meta)

            if not report:
                # Disclose that live EDGAR is currently unreachable, do NOT publish fabricated live data
                logger.info(f"Live SEC EDGAR 13F data currently unavailable for {meta['name']} (CIK {cik}).")
                continue

            # A filing this old is not news, and may mean the filer is gone.
            #
            # Live on 4 September 2026, Appaloosa was publishing a portfolio
            # dated 2015-12-31 -- ten years stale, emitted as a current 13F
            # event, indistinguishable in the stream from Berkshire's
            # 2026-06-30. A 13F is due 45 days after quarter end, so the newest
            # available period is never more than about five months old; a
            # decade-old one means EDGAR returned that filer's LAST filing and
            # there have been none since.
            #
            # That is what a dissolved or deregistered manager looks like from
            # here: not an error, not an empty response, but the final filing
            # served forever as though it were current. Scion Asset Management
            # is the case that prompted this check -- a fund that stopped
            # filing does not announce it, and a collector that only ever asks
            # for "the latest" cannot tell the difference between a manager who
            # has not filed yet this quarter and one who will never file again.
            staleness_days = _report_age_days(report.report_period)
            if staleness_days is not None and staleness_days > MAX_13F_AGE_DAYS:
                logger.warning(
                    "%s (CIK %s) last filed for %s, %d days ago -- beyond the "
                    "%d-day window in which a 13F can still be the current one. "
                    "Not published: this filer appears to have stopped filing. "
                    "Its last known portfolio remains in Redis for reference.",
                    meta["name"], cik, report.report_period,
                    staleness_days, MAX_13F_AGE_DAYS,
                )
                await raw_redis.set(
                    f"sentinel:13f:{cik}:dormant",
                    json.dumps({"last_period": report.report_period,
                                "age_days": staleness_days,
                                "observed_at": datetime.now(timezone.utc).isoformat()}),
                    ex=86400 * 30,
                )
                continue

            report_json = report.model_dump_json()

            # Store in Redis: latest report and list of prominent filers
            await raw_redis.set(f"sentinel:13f:{cik}:latest", report_json, ex=86400 * 30)
            await raw_redis.sadd(PROMINENT_CIKS_KEY, cik)

            # Update consensus accumulator for top holdings
            for h in report.top_holdings:
                if h.ticker:
                    await raw_redis.sadd(f"sentinel:13f:consensus:{h.ticker}:buyers", meta["manager"])

            # Publish verified live event to RAW_FILINGS
            event = RawEvent(
                source="sec_edgar_13f",
                occurred_at=datetime.now(timezone.utc),
                raw_payload={
                    "filer_id": report.filer_id,
                    "filer_name": report.filer_name,
                    "manager_name": report.manager_name,
                    "cik": report.cik,
                    "report_period": report.report_period,
                    "total_value_usd": report.total_portfolio_value_usd,
                    "positions_count": report.total_positions_count,
                    "top_holdings": [p.model_dump() for p in report.top_holdings],
                    "form_type": "13F-HR",
                    "source_type": report.source_type,
                    "is_synthetic": report.is_synthetic,
                    "reliability": 0.99 if not report.is_synthetic else 0.0,
                    "tags": ["filing", "13f", f"filer:{report.filer_id}", "institutional_flow"],
                }
            )
            await producer.send(Topics.RAW_FILINGS, event.model_dump(), key=report.filer_id)
        except Exception as e:
            logger.warning(f"Error fetching live 13F for {meta['name']}: {e}")
    # A filer number that left the table (Pershing Square's changed) would stay on the page as a bare number.
    try:
        stored = {m.decode() if isinstance(m, bytes) else str(m) for m in await raw_redis.smembers(PROMINENT_CIKS_KEY) or ()}
        if gone := stored - set(PROMINENT_FILERS):
            await raw_redis.srem(PROMINENT_CIKS_KEY, *gone)
    except Exception as e:
        swallowed("collector_filings.main.prominent_ciks", e, logger)


async def _edgar_history_loop(session, redis_client) -> None:
    """Rebuild 8-K history from EDGAR for tickers not yet done; daily."""
    from shared.db import get_timescale
    from shared.utils.signal_families import backfill_universe
    from shared.utils.signal_store import EDGAR_8K_HISTORY_DONE_KEY
    from shared.utils.watchlists import WATCHED_EQUITIES_KEY

    await asyncio.sleep(300)
    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            db = await get_timescale()
            tickers = set(backfill_universe())
            tickers |= {(m.decode() if isinstance(m, bytes) else str(m)).upper()
                        for m in (await raw.zrange(WATCHED_EQUITIES_KEY, 0, -1) or [])}
            rows = await db.query("SELECT DISTINCT ticker FROM daily_bars")
            tickers |= {str(r["ticker"]).upper() for r in rows or []}
            cik_to_ticker = resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}
            mapping = history.universe_ciks(cik_to_ticker, tickers)
            # Every ticker of an issuer, share classes included: company_facts
            # resolves ticker -> CIK, which the inverted map above cannot
            # (GOOG, BRK.B; and every bank while that map kept preferreds).
            for r in await db.query("SELECT ticker, cik FROM issuer_ticker") or []:
                mapping.setdefault(str(r["ticker"]).upper(), str(r["cik"]))
            await history.backfill_8k_history(
                session, SEC_HEADERS, db, redis_client, mapping, ITEM_DESCRIPTIONS, EDGAR_8K_HISTORY_DONE_KEY,
            )
            await history.backfill_profiles(session, SEC_HEADERS, db, mapping)
        except Exception as e:
            swallowed("collector_filings.edgar_history", e, logger)
        await asyncio.sleep(86400)


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL SEC EDGAR CORPORATE FILINGS & 13F COLLECTOR")
    logger.info(f"Prominent Institutional Filers: {len(PROMINENT_FILERS)}")
    if "sentinel.local" in SEC_USER_AGENT:
        # Said once at startup rather than buried. EDGAR throttles and then
        # blocks by IP, and the block arrives as empty responses rather than
        # an error, which would look exactly like a quiet filing day.
        logger.warning(
            "SEC_USER_AGENT is still the placeholder (%s). SEC fair-access "
            "expects a contact address that is read; set SEC_USER_AGENT in .env "
            "to avoid being throttled or blocked.", SEC_USER_AGENT,
        )
    logger.info("=" * 60)

    producer = SentinelProducer(service_name="collector-filings")
    await producer.start()

    redis_client = await get_redis()
    dedup = FilingDeduplicator(redis_client)

    # Universal 15s heartbeat
    # Throughput counters. The heartbeat proves this process is alive;
    # these prove it is still producing.
    metrics = _collector_metrics("collector-filings")
    await metrics.start(redis_client)
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "collector-filings"))

    # force_close, for the reason collector-tradfi's EDGAR poller needed it.
    #
    # This session lives for the life of the process and polls SEC on a loop. A
    # keep-alive connection idle between cycles is closed at the far end, and
    # aiohttp then hands the next request a socket nobody is listening on --
    # which does not fail, it hangs until the timeout fires. Live evidence here:
    # 157 suppressed TimeoutErrors on `collector_filings.firehose.fetch (8-K)`,
    # and poll cycles taking 21-26 seconds to ingest nothing.
    #
    # The identical defect was measured and fixed in the Form 4 poller, which
    # went from a failure every three minutes to none. Same root, second
    # service.
    connector = aiohttp.TCPConnector(limit=10, force_close=True)
    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            # The firehose resolves every filer through this registry, so it is
            # loaded explicitly rather than left to whichever 13F fetch happens
            # to run first -- a dependency that holds by accident is one that
            # breaks when the accident changes.
            registry = await load_sec_company_tickers(session, redis_client)

            # And the same registry seeds entity identity for the whole platform.
            #
            # `sentinel:entities:alias` had one writer -- an admin route where a
            # human types one merge at a time -- so it was empty, and
            # `resolve_entity` fell through to the structural fold for every
            # subject in the system. Under that fold "AAPL" and "Apple Inc." are
            # two different entities, which is why agents watching the same
            # company could not corroborate each other and why one company's
            # centrality was split across its spellings.
            #
            # title -> ticker for every SEC registrant is exactly that mapping,
            # already downloaded, previously used only to label 13F rows.
            try:
                seeded = await seed_aliases(
                    redis_client,
                    ((title, ticker) for title, ticker in registry.items()),
                    source="sec_company_tickers",
                    confidence=0.98,
                )
                logger.info(f"Entity alias seed from SEC registry: {seeded} new aliases.")
            except Exception as _exc:
                swallowed("collector_filings.main.seed_aliases", _exc)

            # FINRA short volume and FDA approvals, on their own schedule. Started
            # after the registry loads, because FDA sponsors resolve through it.
            safe_create_task(
                catalysts.run_forever(producer, redis_client, resolve_ticker_dynamically),
                name="catalysts",
            )
            # Who owns what: full 13F holdings for the asset managers, banks and
            # funds in shared.utils.ownership, into the graph and the API.
            safe_create_task(
                ownership.run_forever(producer, redis_client, resolve_ticker_dynamically),
                name="ownership",
            )
            # 8-Ks missed while the host slept, into the study archive only (eight_k_gap.py).
            import eight_k_gap as _eight_k_gap

            async def _issuer_registry() -> dict:
                from shared.db import get_timescale
                found = {str(int(c)): str(t).upper()
                         for c, t in (resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}).items()}
                for r in await (await get_timescale()).query("SELECT ticker, cik FROM issuer_ticker") or []:
                    found.setdefault(str(int(r["cik"])), str(r["ticker"]).upper())
                return found

            async def _eight_k_gap_forever() -> None:
                from shared.db import get_timescale
                await _eight_k_gap.gap_loop(session, await get_timescale(), getattr(redis_client, "raw", redis_client),
                                            SEC_HEADERS, ITEM_DESCRIPTIONS, _issuer_registry)

            safe_create_task(_eight_k_gap_forever(), name="eight-k-gap")
            # Five years of institutional flows for the study (ownership_history.py).
            import ownership_history as _ownership_history
            safe_create_task(_ownership_history.run_forever(resolve_ticker_dynamically), name="ownership-history")
            # 5%+ holders and activists, as they file (Schedule 13D/13G).
            safe_create_task(
                beneficial.run_forever(producer, redis_client, _cik_ticker),
                name="beneficial",
            )
            # Share counts for ranked stocks the SEC frames leave out (multi-class, foreign).
            import vendor_shares as _vendor_shares
            safe_create_task(_vendor_shares.run_forever(), name="vendor-shares")
            # Insiders' notices of proposed sales (Form 144), ahead of the Form 4.
            import form144 as _form144
            safe_create_task(_form144.run_forever(_cik_ticker), name="form144")
            # Ten years of insider trades, routine or opportunistic, for the study.
            import insider_history as _insider_history
            safe_create_task(_insider_history.run_forever(), name="insider-history")
            # Federal contract obligations to listed companies (USAspending).
            safe_create_task(
                contracts.run_forever(producer, redis_client, lambda name: resolve_ticker_dynamically(name)),
                name="contracts",
            )

            # Years of 8-K history into the permanent signal archive, once per
            # company, for every name the platform holds prices for.
            safe_create_task(_edgar_history_loop(session, redis_client), name="edgar-history")
            # FINRA short interest, every settlement since 2020, for the
            # cross-sectional model's days-to-cover feature.
            safe_create_task(short_interest.run_forever(), name="short-interest")
            # Reported financials (SEC XBRL frames) for the model's value,
            # profitability, investment and accruals features.
            safe_create_task(
                fundamentals.run_forever(
                    SEC_HEADERS, redis_client,
                    lambda: {str(int(k)): str(v).upper()
                             for k, v in (resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}).items()
                             if str(k).strip().isdigit()},
                ),
                name="fundamentals",
            )
            # Every fact with its filing date (SEC company facts): the point-
            # in-time source the model reads; frames stay as a cross-check.
            safe_create_task(company_facts.run_forever(SEC_HEADERS), name="company-facts")
            # Consumer complaints (CFPB), CEO pay (DEF 14A XBRL), recalls (NHTSA/openFDA),
            # workforce (H-1B/WARN), and innovation (FCC/PatentsView).
            import public_corp_expansion as _pub_corp
            import public_corp_wave4 as _pub_corp_w4
            _cik_map_fn = lambda: {str(int(k)): str(v).upper()
                                   for k, v in (resolve_ticker_dynamically.__globals__.get("_DYNAMIC_CIK_TO_TICKER") or {}).items()
                                   if str(k).strip().isdigit()}
            safe_create_task(_pub_corp.run_forever(SEC_HEADERS, _cik_map_fn, redis_client=redis_client), name="public-corp-expansion")
            safe_create_task(_pub_corp_w4.run_forever(SEC_HEADERS, _cik_map_fn, redis_client=redis_client), name="public-corp-wave4")

            # Flagged 8-Ks of every listed company, from the feed the firehose reads anyway.
            import red_flag_feeds as _red_flag_feeds
            from shared.db import get_timescale
            _feed_flags = _red_flag_feeds.FeedFlags(get_timescale, _cik_map_fn, producer, getattr(redis_client, "raw", None))
            # The same 8-Ks by company number, with their text (eight_k_text.py). Stored only; nothing is published from it.
            import eight_k_text as _eight_k_text
            _record_8k = _eight_k_text.FeedRecorder(get_timescale, _cik_map_fn, resolve_ticker_dynamically)
            safe_create_task(_eight_k_text.run_forever(get_timescale, session, SEC_HEADERS), name="eight-k-text")

            async def _on_8k(records: list) -> None:
                await _feed_flags(records)
                await _record_8k(records)

            # Fetch live 13F filings from SEC EDGAR on startup
            await seed_prominent_13f_reports(session, producer, redis_client)

            cycle = 0
            while True:
                cycle += 1
                t0 = time.time()

                # 1. Fetch watched equities dynamically from Redis
                tickers = list(BASE_CIK_MAP.keys())
                if redis_client:
                    try:
                        raw_redis = getattr(redis_client, "raw", redis_client)
                        # Newest first: this loop's budget goes to what was just promoted, not to the stalest names on a longer list.
                        dynamic_tickers = await raw_redis.zrevrange(WATCHED_EQUITIES_KEY, 0, 50)
                        for t in dynamic_tickers:
                            sym = t.decode("utf-8") if isinstance(t, bytes) else str(t)
                            if sym not in tickers:
                                tickers.append(sym)
                    except Exception as _exc:
                        swallowed("collector_filings.main", _exc)

                tasks = []
                for ticker in tickers:
                    cik = await get_cik_for_ticker(ticker, redis_client)
                    if cik:
                        tasks.append(poll_company_filings(session, producer, dedup, ticker, cik))

                # Breadth, alongside the per-ticker depth above: every 8-K,
                # S-1 and 424B filed anywhere, not only by the twenty names in
                # BASE_CIK_MAP. Both paths share `dedup`, so a filing from a
                # watched company is published exactly once whichever sees it.
                tasks.append(
                    poll_edgar_firehose(
                        session, producer, dedup, SEC_HEADERS,
                        ITEM_DESCRIPTIONS, resolve_ticker_dynamically, publishes=_publishes, on_8k=_on_8k,
                        ticker_of_cik=_cik_ticker if collection_switches.on(collection_switches.MATCH_BY_CIK) else None,
                    )
                )

                results = await asyncio.gather(*tasks, return_exceptions=True)
                for r in results:
                    if isinstance(r, BaseException):
                        logger.warning(f"EDGAR poll task failed: {type(r).__name__}: {r}")
                new_filings = sum(r for r in results if isinstance(r, int))
                elapsed = time.time() - t0
                logger.info(
                    f"EDGAR Poll Cycle #{cycle}: Ingested {new_filings} filings across "
                    f"{len(tasks) - 1} watched companies + the current-filings feed in {elapsed:.1f}s"
                )

                # Sleep on yield, not on the clock.
                #
                # Measured over seven days, filings by hour UTC: hour 20 carries
                # 527 (the post-close 8-K and Form 4 surge), hours 10-21 carry
                # 107-212 each, and hours 0, 1, 4-9 and 22 carry ZERO, every
                # day. At a flat 90s that is ~360 cycles a night, each taking
                # 21-26 seconds, to ingest nothing.
                #
                # Pacing by the *market session* would be wrong here and worth
                # saying why: filings peak in the hour the equity calendar calls
                # AFTER_HOURS, which carries a 3x slowdown, so session pacing
                # would back this feed off exactly when it is busiest. Yield is
                # the honest signal -- it needs no timezone and follows a
                # publication schedule that changes without anyone editing a
                # table.
                #
                # Nine dead hours: 360 cycles becomes 38. One filing resets it
                # to the base interval immediately.
                await asyncio.sleep(_poll_pacer.after(new_filings))
    finally:
        hb_task.cancel()
        await producer.close()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())
