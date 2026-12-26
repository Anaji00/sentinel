"""
services/collector-macro/regulatory.py

REGULATORY & LEGISLATIVE POLICY TRACKER (§2.4)
==============================================
Polls the Federal Register API and legislative actions for policy decisions
affecting tracked equities, semiconductor supply chains, and export controls:
- BIS / Commerce: Export controls, Entity List additions, AI chip restrictions
- FTC / DOJ: Antitrust actions, merger challenges
- USTR: Section 301 tariffs, trade policy
- DOE / FCC / FDA: Energy, spectrum, and biotech regulatory actions

Publishes RawEvent(source="federal_register", trade_type="REGULATORY_ACTION")
to Kafka `Topics.RAW_NEWS` / `Topics.RAW_TRADFI` with `REGULATORY_EXPOSURE` graph links.
"""

import logging
import re
import time
from datetime import datetime, timezone

import aiohttp

from shared.kafka import SentinelProducer, Topics
from shared.models import RawEvent
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils import source_time
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("collector.macro.regulatory")

FEDERAL_REGISTER_API = "https://www.federalregister.gov/api/v1/documents.json"

TARGET_KEYWORDS = [
    "export controls",
    "semiconductor",
    "advanced computing",
    "antitrust",
    "Section 301",
    "foreign investment",
    "critical minerals",
    "artificial intelligence",
    "entity list",
]

_KEYWORD_CURSOR = 0

# Tickers exposed by sector keywords
KEYWORD_TO_TICKERS = {
    "semiconductor": ["NVDA", "AMD", "INTC", "TSM", "ASML", "AVGO", "QCOM"],
    "export controls": ["NVDA", "AMD", "ASML", "KLAC", "LRCX", "AMAT"],
    "advanced computing": ["NVDA", "MSFT", "GOOGL", "AMZN", "META"],
    "Section 301": ["AAPL", "TSLA", "NKE", "BABA"],
}
# Many acts have a section 301; only the Trade Act's is the tariff power.
_OTHER_SECTION_301 = re.compile(r"\bsection 301(?:\(\w+\))*\s+of\s+(?!the trade act\b)", re.I)
_SECTION_301 = re.compile(r"\bsection 301\b", re.I)


def affected_tickers(text: str) -> list[str]:
    """The stocks a document's title and abstract concern, by sector phrase."""
    out: list[str] = []
    for phrase, tickers in KEYWORD_TO_TICKERS.items():
        if phrase == "Section 301":
            hit = bool(_SECTION_301.search(_OTHER_SECTION_301.sub(" ", text)))
        else:
            hit = phrase.lower() in text.lower()
        if hit:
            out.extend(t for t in tickers if t not in out)
    return out


class RegulatoryDeduplicator:
    def __init__(self, redis_client):
        self.redis = redis_client
        self.key = "sentinel:seen:regulatory"

    async def is_seen(self, doc_num: str) -> bool:
        if not self.redis:
            return False
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            score = await raw_redis.zscore(self.key, doc_num)
            return score is not None
        except Exception as exc:
            # Unknown is not new: every poll of an outage used to publish the whole page again. Nothing is marked, so the next poll asks again.
            swallowed("collector_macro.seen_unreadable", exc, logger)
            return True

    async def mark_seen(self, doc_num: str):
        if not self.redis:
            return
        try:
            raw_redis = getattr(self.redis, "raw", self.redis)
            now = time.time()
            pipe = raw_redis.pipeline()
            pipe.zadd(self.key, {doc_num: now})
            cutoff = now - (60 * 86400)
            pipe.zremrangebyscore(self.key, 0, cutoff)
            await pipe.execute()
        except Exception as e:
            swallowed("collector_macro.seen_unwritable", e, logger)


async def poll_federal_register(
    session: aiohttp.ClientSession,
    producer: SentinelProducer,
    dedup: RegulatoryDeduplicator,
) -> int:
    """
    Queries Federal Register API for recent rules and notices in target areas.
    """
    global _KEYWORD_CURSOR
    new_count = 0
    headers = {"User-Agent": "Sentinel-Intelligence-Platform/1.0"}

    total_keywords = len(TARGET_KEYWORDS)
    batch_size = min(4, total_keywords)
    start = _KEYWORD_CURSOR % total_keywords if total_keywords else 0
    batch = [TARGET_KEYWORDS[(start + i) % total_keywords] for i in range(batch_size)]
    if total_keywords:
        _KEYWORD_CURSOR = (start + len(batch)) % total_keywords

    for kw in batch:  # Rotate 4 search terms per cycle across all TARGET_KEYWORDS
        params = [
            ("conditions[term]", kw),
            ("conditions[type][]", "RULE"),
            ("conditions[type][]", "PRORULE"),
            ("conditions[type][]", "NOTICE"),
            # Only what is recent: a rare keyword's five newest documents can be years old.
            ("conditions[publication_date][gte]", (datetime.now(timezone.utc) - source_time.LIVE_LIMIT["federal_register"]).date().isoformat()),
            ("order", "newest"),
            ("per_page", "5"),
        ]

        try:
            async with session.get(FEDERAL_REGISTER_API, params=params, headers=headers, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    _collector_metrics("collector-macro").upstream_error("federal_register")
                    continue
                data = await resp.json()

            results = data.get("results", [])
            for doc in results:
                doc_num = doc.get("document_number")
                if not doc_num or await dedup.is_seen(doc_num):
                    continue

                stamp = source_time.resolve(datetime.now(timezone.utc), doc.get("publication_date"),
                                            limit=source_time.LIVE_LIMIT["federal_register"])
                if stamp.stale:
                    _collector_metrics("collector-macro").rejected("federal_register_stale")
                    dropped("collector_macro.federal_register_stale", "a document older than the live window was not published", logger, detail=doc_num)
                    await dedup.mark_seen(doc_num)
                    continue

                title = doc.get("title", "Regulatory Policy Action")
                abstract = doc.get("abstract") or title
                doc_type = doc.get("type", "RULE")
                pub_date = doc.get("publication_date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
                doc_url = doc.get("html_url", "")
                agencies = [a.get("name", "") for a in doc.get("agencies", [])]
                primary_agency = agencies[0] if agencies else "Federal Regulatory Body"

                # Match affected equities
                affected = affected_tickers(f"{title} {abstract}")

                event = RawEvent(
                    source="federal_register",
                    occurred_at=stamp.at,
                    raw_payload={
                        "time_basis": stamp.basis,
                        "document_number": doc_num,
                        "title": title,
                        "summary": f"{primary_agency} {doc_type}: {abstract[:400]}",
                        "agency": primary_agency,
                        "agencies": agencies,
                        "action_type": doc_type,
                        "publication_date": pub_date,
                        "regulation_url": doc_url,
                        "query_keyword": kw,
                        "affected_tickers": affected,
                        "trade_type": "REGULATORY_ACTION",
                        "source_type": "primary_filing",
                        "reliability": 0.95,
                        "tags": ["regulatory", "policy", f"agency:{primary_agency.lower().replace(' ', '_')}", f"keyword:{kw}"],
                    }
                )

                await producer.send(Topics.RAW_NEWS, event.model_dump(), key=doc_num)
                await dedup.mark_seen(doc_num)
                new_count += 1

        except Exception as e:
            swallowed("collector_macro.federal_register", e, logger)
            _collector_metrics("collector-macro").upstream_error("federal_register")

    return new_count
