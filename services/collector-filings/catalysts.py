"""
services/collector-filings/catalysts.py

Two free catalyst feeds for listed equities: FINRA short volume and FDA approvals.

FINRA publishes, each trading day, every symbol's short-sale volume against its
total volume across the reporting venues. A name whose short share jumps well
above its own recent norm is being leaned on, and nothing else on the platform
measures that. The FDA's approvals are the catalyst a biotech is priced for.
Both arrive as finished events: the collector measures them against their own
history and sends them through enrichment unchanged, like the FRED releases.
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from statistics import mean, pstdev
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from shared.utils.collector_metrics import parser_skip
from shared.kafka import SentinelProducer, Topics
from shared.models import NormalizedEvent, EventType, Entity, EntityType, FinancialData, RawEvent
from shared.models.events import RegulatoryData
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils import score_resolution
from shared.utils.quote_cache import quote_key

logger = logging.getLogger("collector.catalysts")

CATALYST_INTERVAL_SEC = 1800

# ── FINRA short volume ────────────────────────────────────────────────────────

FINRA_URL = "https://cdn.finra.org/equity/regsho/daily/CNMSshvol{day}.txt"
FINRA_STATE_KEY = "sentinel:catalysts:finra:last_day"
SHORT_HISTORY_KEY = "sentinel:shortvol:{symbol}"
SHORT_HISTORY_DAYS = 20
SHORT_MIN_HISTORY = 10
# Thin names swing on a handful of prints; below this a ratio is noise.
SHORT_MIN_TOTAL_VOLUME = 500_000
# A spike: at least this share short, and this far above the name's own mean.
SHORT_SPIKE_FLOOR = 0.55
SHORT_SPIKE_JUMP = 0.10
# Standard deviations above the name's own norm. A fixed jump alone is easy for
# a name whose ratio swings and nearly impossible for a steady one; scaling by
# the name's own dispersion is what makes "unusual for this stock" mean the same
# thing everywhere. The floor stops a flat history producing infinite scores.
SHORT_SPIKE_Z = 2.0
SHORT_MIN_SD = 0.03
# Files read once to seed every name's history, so spikes are measurable from
# the first day rather than ten trading days after deploy.
SHORT_SEED_CALENDAR_DAYS = 32
FINRA_SEEDED_KEY = "sentinel:catalysts:finra:seeded"


def parse_short_volume(text: str) -> Dict[str, Tuple[float, float]]:
    """{symbol: (short_volume, total_volume)} from FINRA's pipe-delimited file."""
    out: Dict[str, Tuple[float, float]] = {}
    for line in (text or "").splitlines()[1:]:
        parts = line.split("|")
        if len(parts) < 5:
            continue  # the trailer is a bare row count
        try:
            short, total = float(parts[2]), float(parts[4])
        except ValueError:
            parser_skip("collector-filings", "parse_short_volume")
            continue
        sym = parts[1].strip().upper()
        if sym and total > 0:
            out[sym] = (short, total)
    return out


def short_spike(ratio: float, history: List[float]) -> bool:
    """Whether today's short share is a spike against the name's own history:
    above the floor, a real jump, and at least SHORT_SPIKE_Z of its own
    standard deviations above its mean (Diether, Lee & Werner 2009: rising
    short selling predicts negative abnormal returns)."""
    if len(history) < SHORT_MIN_HISTORY:
        return False
    mu = mean(history)
    sd = max(SHORT_MIN_SD, (sum((h - mu) ** 2 for h in history) / len(history)) ** 0.5)
    return (
        ratio >= SHORT_SPIKE_FLOOR
        and ratio >= mu + SHORT_SPIKE_JUMP
        and (ratio - mu) / sd >= SHORT_SPIKE_Z
    )


def short_spike_event(symbol: str, day: str, ratio: float, history: List[float],
                      total: float) -> NormalizedEvent:
    base = mean(history)
    jump = ratio - base
    score = round(min(0.95, 0.55 + jump * 1.5), 3)
    # Stored beside the score so a less saturated score can be replayed and tested on the events already recorded: 21% of 442 events sat on the
    # 0.95 cap (13 Nov 2026). The score itself is unchanged until that replay is run.
    # The same spread the gate used to decide this fired (population sd, floored at SHORT_MIN_SD), so a replay of the stored z agrees with
    # what fired; an unfloored sd on a flat history gave a z the gate never saw.
    spread = max(SHORT_MIN_SD, pstdev(history)) if len(history) > 1 else 0.0
    z_tag = f"short_vol_z:{(jump / spread):.2f}" if spread > 0 else "short_vol_z:na"
    if score_resolution.v2_enabled():
        score = score_resolution.short_volume_score(score, score_resolution.short_volume_z(ratio, history))
    occurred = datetime.strptime(day, "%Y%m%d").replace(hour=22, tzinfo=timezone.utc)
    return NormalizedEvent(
        event_id=f"shortvol_{symbol}_{day}_{uuid.uuid4().hex[:6]}",
        type=EventType.MARKET_ANOMALY,
        occurred_at=occurred,
        collected_at=datetime.now(timezone.utc),
        source="finra_short_volume",
        source_reliability=0.95,
        primary_entity=Entity(id=symbol, name=symbol, type=EntityType.INSTRUMENT),
        headline=f"Short volume spike: {symbol} {ratio:.0%} of volume short vs {base:.0%} 20-day norm",
        summary=(
            f"FINRA reported {ratio:.1%} of {symbol}'s {total:,.0f} shares traded on "
            f"{occurred.date()} as short sales, against a {len(history)}-day mean of "
            f"{base:.1%} (+{jump:.1%})."
        ),
        anomaly_score=score,
        # FINRA's files carry fractional shares (600165.526789); the
        # model's volume is whole shares, and a float failed validation, so
        # no spike event could be built.
        financial_data=FinancialData(ticker=symbol, volume=int(round(total)), trade_type="SHORT_VOLUME"),
        tags=["short_volume_spike", "tradfi", f"exposes:{symbol}", z_tag, f"short_vol_jump:{jump:.4f}"],
        region="US",
    )


async def _fetch_day(session, day: str) -> Dict[str, Tuple[float, float]]:
    async with session.get(FINRA_URL.format(day=day), headers={"User-Agent": "Mozilla/5.0"}) as resp:
        if resp.status != 200:
            return {}
        return parse_short_volume(await resp.text())


async def poll_short_volume(session, producer: Optional[SentinelProducer], redis_client: Any) -> int:
    """Process every FINRA file not yet seen, oldest first. Returns spikes emitted.

    This read only the newest unseen file and never looked back, so every name
    started with one day of history and could not be judged for ten trading
    days -- 273 names, each holding a single day, when this was measured. The
    first run now seeds a month of history without publishing it, and any day
    missed between runs is processed in order rather than skipped."""
    raw = getattr(redis_client, "raw", redis_client)
    today = datetime.now(timezone.utc).date()
    seeding = not await raw.get(FINRA_SEEDED_KEY)
    last = await raw.get(FINRA_STATE_KEY)
    last = last.decode() if isinstance(last, bytes) else last
    span = SHORT_SEED_CALENDAR_DAYS if seeding else 7
    days = [(today - timedelta(days=b)).strftime("%Y%m%d") for b in range(span, -1, -1)]
    if seeding:
        # History is rebuilt from the files, so earlier partial lists are cleared
        # rather than doubled.
        last = None
        async for k in raw.scan_iter(match=SHORT_HISTORY_KEY.format(symbol="*"), count=1000):
            await raw.delete(k)
    emitted = 0
    newest_seen = last
    yesterday = (today - timedelta(days=1)).strftime("%Y%m%d")
    for day in days:
        if last and day <= last:
            continue
        rows = await _fetch_day(session, day)
        if not rows:
            continue
        # Seeding writes history only; a spike in a file weeks old is not news.
        emit = (not seeding) or day >= yesterday
        n = await _process_short_day(day, rows, producer if emit else None, raw)
        emitted += n
        newest_seen = day
        logger.info("FINRA short volume %s: %s symbols, %s spike(s)%s.",
                    day, len(rows), n, "" if emit else " (seeding)")
    if newest_seen:
        await raw.set(FINRA_STATE_KEY, newest_seen)
    if seeding:
        await raw.set(FINRA_SEEDED_KEY, today.isoformat())
    return emitted


async def _process_short_day(day, rows, producer, raw) -> int:
    # Only names the platform prices: a spike in something it cannot quote is
    # nothing an agent can act on.
    symbols = [s for s, (_, total) in rows.items() if total >= SHORT_MIN_TOTAL_VOLUME]
    pipe = raw.pipeline()
    for s in symbols:
        pipe.exists(quote_key(s))
    quoted = [s for s, ok in zip(symbols, await pipe.execute()) if ok]
    emitted = 0
    for s in quoted:
        short, total = rows[s]
        ratio = short / total
        key = SHORT_HISTORY_KEY.format(symbol=s)
        history = [float(v) for v in await raw.lrange(key, 0, SHORT_HISTORY_DAYS - 1)]
        if producer is not None and short_spike(ratio, history):
            await _publish(producer, short_spike_event(s, day, ratio, history, total))
            emitted += 1
        await raw.lpush(key, f"{ratio:.4f}")
        await raw.ltrim(key, 0, SHORT_HISTORY_DAYS - 1)
        await raw.expire(key, 45 * 86400)
    return emitted


# ── FDA approvals ─────────────────────────────────────────────────────────────

OPENFDA_URL = "https://api.fda.gov/drug/drugsfda.json"
FDA_SEEN_KEY = "sentinel:catalysts:fda:seen"
FDA_LOOKBACK_DAYS = 7

# FDA sponsor names that never match an SEC registrant title: subsidiaries
# and house abbreviations of the listed parents.
SPONSOR_TICKERS: Dict[str, str] = {
    "ELI LILLY": "LLY", "LILLY": "LLY",
    "MERCK SHARP DOHME": "MRK", "MERCK SHARP": "MRK",
    "JANSSEN": "JNJ", "JOHNSON AND JOHNSON": "JNJ",
    "GENENTECH": "RHHBY", "HOFFMANN LA ROCHE": "RHHBY",
    "NOVARTIS": "NVS", "SANDOZ": "SDZNY",
    "ASTRAZENECA": "AZN", "GLAXOSMITHKLINE": "GSK", "GSK": "GSK",
    "SANOFI": "SNY", "SANOFI AVENTIS": "SNY", "GENZYME": "SNY",
    "NOVO NORDISK": "NVO", "TAKEDA": "TAK", "BAYER": "BAYRY",
    "BRISTOL MYERS SQUIBB": "BMY", "ABBVIE": "ABBV", "PFIZER": "PFE",
    "TEVA": "TEVA", "VERTEX": "VRTX", "REGENERON": "REGN",
}

_ABBREVIATIONS = (
    (r"\bPHARMS\b", "PHARMACEUTICALS"), (r"\bPHARMA\b", "PHARMACEUTICALS"),
    (r"\bHLTHCARE\b", "HEALTHCARE"), (r"\bLABS\b", "LABORATORIES"),
    (r"\bTHERAP\b", "THERAPEUTICS"), (r"\bINTL\b", "INTERNATIONAL"),
)
_NOISE = re.compile(r"\b(USA|US|INC|LLC|LTD|CORP|CO|AND|&|AG|SA|PLC|NV|GMBH)\b")


def sponsor_ticker(sponsor: str, resolver: Callable[[str], Optional[str]]) -> Optional[str]:
    """The listed ticker of an FDA sponsor, or None when it has no listing."""
    name = re.sub(r"[^A-Z0-9 ]", " ", (sponsor or "").upper())
    name = " ".join(name.split())
    if not name:
        return None
    expanded = name
    for pat, rep in _ABBREVIATIONS:
        expanded = re.sub(pat, rep, expanded)
    stripped = " ".join(_NOISE.sub(" ", expanded).split())
    for candidate in (name, expanded, stripped):
        for known, ticker in SPONSOR_TICKERS.items():
            if candidate == known or candidate.startswith(known + " "):
                return ticker
    for candidate in (expanded, stripped, name):
        try:
            hit = resolver(candidate)
        except Exception:
            hit = None
        if hit:
            return hit
    return None


def parse_approvals(results: Iterable[Dict[str, Any]], since: date) -> List[Dict[str, Any]]:
    """Original NDA/BLA approvals dated on or after `since`.

    openFDA's date and type filters each match any submission on the
    application, not the same one, so the pairing is checked here.
    """
    out = []
    for app in results or []:
        number = str(app.get("application_number") or "")
        if not number.startswith(("NDA", "BLA")):
            continue  # generics (ANDA) rarely move a listed sponsor
        for sub in app.get("submissions") or []:
            if sub.get("submission_type") != "ORIG" or sub.get("submission_status") != "AP":
                continue
            try:
                when = datetime.strptime(str(sub.get("submission_status_date")), "%Y%m%d").date()
            except ValueError:
                parser_skip("collector-filings", "parse_approvals")
                continue
            if when < since:
                continue
            brands = sorted({p.get("brand_name") for p in app.get("products") or [] if p.get("brand_name")})
            out.append({
                "application": number, "sponsor": app.get("sponsor_name") or "",
                "date": when, "brands": brands,
                "class": str(sub.get("submission_class_code") or ""),
            })
    return out


def approval_event(approval: Dict[str, Any], ticker: str) -> NormalizedEvent:
    novel = approval["class"] in ("TYPE 1", "TYPE 1/4") or approval["application"].startswith("BLA")
    score = 0.85 if novel else 0.6
    brands = ", ".join(approval["brands"][:3]) or approval["application"]
    occurred = datetime.combine(approval["date"], datetime.min.time(), tzinfo=timezone.utc)
    kind = "new molecular entity / biologic" if novel else "new application"
    return NormalizedEvent(
        event_id=f"fda_{approval['application']}_{approval['date']:%Y%m%d}",
        type=EventType.REGULATORY_EVENT,
        occurred_at=occurred,
        collected_at=datetime.now(timezone.utc),
        source="openfda",
        source_reliability=0.99,
        primary_entity=Entity(id=ticker, name=approval["sponsor"], type=EntityType.INSTRUMENT),
        headline=f"FDA approval: {brands} ({approval['sponsor']}, {ticker})",
        summary=f"FDA approved {approval['application']} ({kind}) for {approval['sponsor']} on {approval['date']}.",
        anomaly_score=score,
        regulatory_data=RegulatoryData(
            agency="FDA", action_type="approval", title=f"{brands} approval",
            document_number=approval["application"], publication_date=approval["date"].isoformat(),
            affected_tickers=[ticker],
        ),
        tags=["fda_approval", "regulatory", f"exposes:{ticker}"] + (["novel_approval"] if novel else []),
        region="US",
    )


async def poll_fda(session, producer, redis_client, resolver) -> int:
    raw = getattr(redis_client, "raw", redis_client)
    since = datetime.now(timezone.utc).date() - timedelta(days=FDA_LOOKBACK_DAYS)
    params = {
        "search": f"submissions.submission_status_date:[{since:%Y%m%d}+TO+{datetime.now(timezone.utc):%Y%m%d}]",
        "limit": "100",
    }
    url = OPENFDA_URL + "?search=" + params["search"] + "&limit=" + params["limit"]
    async with session.get(url) as resp:
        if resp.status == 404:
            return 0  # openFDA answers 404 for "no matches"
        resp.raise_for_status()
        results = (await resp.json()).get("results") or []
    emitted = 0
    for approval in parse_approvals(results, since):
        marker = f"{approval['application']}:{approval['date']:%Y%m%d}"
        if await raw.sismember(FDA_SEEN_KEY, marker):
            continue
        ticker = sponsor_ticker(approval["sponsor"], resolver)
        if not ticker:
            await raw.sadd(FDA_SEEN_KEY, marker)
            await raw.expire(FDA_SEEN_KEY, 60 * 86400)
            dropped("collector_filings.fda_unlisted_sponsor", "sponsor has no listed ticker",
                    logger, detail=approval["sponsor"][:60])
            _collector_metrics("collector-filings").rejected("fda_unlisted_sponsor")
            continue
        await _publish(producer, approval_event(approval, ticker))
        await raw.sadd(FDA_SEEN_KEY, marker)
        await raw.expire(FDA_SEEN_KEY, 60 * 86400)
        emitted += 1
    return emitted


# ── shared ────────────────────────────────────────────────────────────────────

async def _publish(producer, event: NormalizedEvent) -> None:
    """Through enrichment unchanged, so it is stored as well as read."""
    if producer is None:
        return
    raw_event = RawEvent(source=event.source, occurred_at=event.occurred_at,
                         raw_payload={"normalized_event": event.model_dump(mode="json")})
    await producer.send(Topics.RAW_TRADFI, raw_event.model_dump(), key=event.primary_entity.id)


async def run_forever(producer, redis_client, resolver) -> None:
    import aiohttp
    while True:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as session:
                for name, call in (
                    ("short_volume", poll_short_volume(session, producer, redis_client)),
                    ("fda", poll_fda(session, producer, redis_client, resolver)),
                ):
                    try:
                        await call
                    except Exception as e:
                        swallowed(f"collector_filings.catalysts.{name}", e, logger)
        except Exception as e:
            swallowed("collector_filings.catalysts.session", e, logger)
        await asyncio.sleep(CATALYST_INTERVAL_SEC)
