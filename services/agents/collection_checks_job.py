"""
services/agents/collection_checks_job.py

Two daily checks of what the collectors deliver, stored and published nowhere:

  * news tags: Alpaca's articles about ranked stocks against the live headlines (shared/utils/news_tag_check.py). A UTC day is read once the day after
    it has ended, so a report that came a day later is still found. Tables news_tag_check and news_tag_check_daily;
  * earnings release times: each reported result against the 8-K that carries it (shared/utils/earnings_release.py). The last RESULT_DAYS are read
    again each day, because a filing can come after the vendor's figure. Table earnings_release_times. The event's own time is left as it is.

Database and Redis only: no outside request and no model.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from shared.utils import earnings_release as er
from shared.utils import news_tag_check as nt
from shared.utils.company_table import CompanyTable, build, companies_in
from shared.utils.development_calls import as_time
from shared.utils.entity_resolution import load_aliases
from shared.utils.market_cap import large_caps
from shared.utils.quiet_failures import swallowed
from shared.utils.source_report import days_due
from shared.utils.stock_news import EVENT_SOURCE

logger = logging.getLogger("agent.collection_checks")

FIRST_DELAY_SEC = 20 * 60
POLL_SEC = 6 * 3600
RESULT_DAYS = 10
_RANKED_SQL = """
    SELECT DISTINCT ticker FROM factor_scores_daily
    WHERE horizon = 'monthly' AND as_of = (SELECT max(as_of) FROM factor_scores_daily WHERE horizon = 'monthly')
"""
_NEWS_SQL = f"""
    SELECT id, created_at, symbols, headline FROM stock_news
    WHERE created_at >= $1 AND created_at < $2 AND cardinality(symbols) BETWEEN 1 AND {nt.MAX_SYMBOLS}
"""
# Alpaca's own strongly toned articles become events too; they are the other side of the comparison.
_LIVE_SQL = """
    SELECT event_id::text AS event_id, source, headline, collected_at, tags, primary_entity_id, primary_entity_type FROM events
    WHERE type = 'headline' AND occurred_at >= $1 AND occurred_at < $2 AND source IS DISTINCT FROM $3 AND headline IS NOT NULL
"""
_CHECK_COLUMNS = ("news_id", "ticker", "news_at", "headline", "result", "live_event_id", "live_source", "live_headline", "live_tickers",
                  "live_minutes_later")
_CHECK_SQL = """
    INSERT INTO news_tag_check (news_id, ticker, news_at, headline, result, live_event_id, live_source, live_headline, live_tickers, live_minutes_later)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (news_id, ticker) DO NOTHING
"""
_DAY_SQL = """
    INSERT INTO news_tag_check_daily (day, compared, not_found, agrees, no_tag, other_tag, live_headlines, median_minutes_later)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (day) DO NOTHING
"""
_DONE_SQL = "SELECT day FROM news_tag_check_daily WHERE day >= $1::date - 10"
# Only results seen since 8-Ks are kept by company number: an earlier one has no filing to be matched with.
_RESULTS_SQL = """
    SELECT DISTINCT ON (1, 2) primary_entity_id AS ticker, (financial_data->>'earnings_report_date')::date AS report_date, occurred_at AS seen_at,
           financial_data->>'earnings_session' AS vendor_session
    FROM events WHERE type = 'earnings_surprise' AND source = 'finnhub_earnings' AND occurred_at >= $1
      AND occurred_at >= (SELECT min(first_seen_at) FROM eight_k_filings) AND financial_data->>'earnings_report_date' ~ '^\\d{4}-\\d{2}-\\d{2}$'
    ORDER BY 1, 2, 3
"""
_FILINGS_SQL = """
    SELECT accession, ticker, form, filed_at FROM eight_k_filings WHERE filed_at >= $1 AND $2 = ANY(items)
"""
_RELEASE_COLUMNS = ("ticker", "report_date", "seen_at", "accession", "released_at", "session", "vendor_session", "minutes_to_platform")
_RELEASE_SQL = """
    INSERT INTO earnings_release_times (ticker, report_date, seen_at, accession, released_at, session, vendor_session, minutes_to_platform)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (ticker, report_date) DO UPDATE SET accession = EXCLUDED.accession, released_at = EXCLUDED.released_at, session = EXCLUDED.session,
        vendor_session = EXCLUDED.vendor_session, minutes_to_platform = EXCLUDED.minutes_to_platform
    WHERE EXCLUDED.accession IS NOT NULL
"""


class CollectionChecksJob:
    def __init__(self, db: Any, redis_client: Any = None):
        self.db = db
        self.redis = redis_client

    async def _rows(self, column: str, sql: str, *args: Any) -> List[Dict[str, Any]]:
        """The rows with `column` as a time again: the database layer returns timestamps as text."""
        return [{**r, column: as_time(r[column]) if r[column] else None} for r in await self.db.query(sql, *args) or []]

    async def run(self) -> None:
        await asyncio.sleep(FIRST_DELAY_SEC)
        while True:
            for name, check in (("news_tags", self.news_tags_due), ("release_times", self.release_times)):
                try:
                    await check(datetime.now(timezone.utc))
                except Exception as e:                  # one check failing leaves the other running
                    swallowed("agents.collection_checks.pass", e, logger, detail=name)
            await asyncio.sleep(POLL_SEC)

    async def news_tags_due(self, now: datetime) -> List[date]:
        yesterday = now.date() - timedelta(days=1)      # a day counts as finished once its late reports are in too
        due = days_due([r["day"] for r in await self.db.query(_DONE_SQL, yesterday) or []], yesterday)
        for day in due:
            await self.news_tags(day)
        return due

    async def _names(self) -> Optional[CompanyTable]:
        """The company names a headline may word a stock by, or None: the check then knows a company by our tags alone, as it did before."""
        if self.redis is None:
            return None
        try:
            aliases = await load_aliases(self.redis.raw)
            large = await large_caps(self.redis) if aliases else None
            return await asyncio.to_thread(build, aliases, large or set()) if aliases else None
        except Exception as e:
            swallowed("agents.collection_checks.names", e, logger)
            return None

    async def news_tags(self, day: date) -> int:
        start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
        end = start + timedelta(days=1)
        ranked = [str(r["ticker"]) for r in await self.db.query(_RANKED_SQL) or []]
        news = await self._rows("created_at", _NEWS_SQL, start, end)
        if not ranked or not news:                      # a day without either is not a day on which nothing was missed
            logger.info("News tags %s: nothing to compare (%s ranked stocks, %s articles)", day, len(ranked), len(news))
            return 0
        names = await self._names()
        found = await self._rows("collected_at", _LIVE_SQL, start - nt.WINDOW, end + nt.WINDOW, EVENT_SOURCE)

        def compared() -> List[Dict[str, Any]]:
            live = [nt.live_headline(r, [t for t, _ in companies_in(str(r["headline"]), names)] if names else ()) for r in found]
            return nt.compare(news, live, ranked)

        rows = await asyncio.to_thread(compared)
        counts, median = nt.summary(rows)
        if rows:
            await self.db.execute_many(_CHECK_SQL, [tuple(r[c] for c in _CHECK_COLUMNS) for r in rows])
        # Last: this row marks the day as compared.
        await self.db.execute(_DAY_SQL, day, len(rows), counts.get(nt.NOT_FOUND, 0), counts.get(nt.AGREES, 0), counts.get(nt.NO_TAG, 0),
                              counts.get(nt.OTHER_TAG, 0), len(found), median)
        logger.info("News tags %s: %s articles on ranked stocks against %s live headlines: %s; live feeds %s min later (median)",
                    day, len(rows), len(found), counts, median)
        return len(rows)

    async def release_times(self, now: datetime) -> int:
        since = now - timedelta(days=RESULT_DAYS)
        results = await self._rows("seen_at", _RESULTS_SQL, since)
        if not results:
            return 0
        rows = er.rows(results, await self._rows("filed_at", _FILINGS_SQL, since - timedelta(days=5), er.RESULTS_ITEM))
        await self.db.execute_many(_RELEASE_SQL, [tuple(r[c] for c in _RELEASE_COLUMNS) for r in rows])
        logger.info("Earnings release times: %s results, %s matched to an 8-K", len(rows), sum(r["accession"] is not None for r in rows))
        return len(rows)


__all__ = ["CollectionChecksJob"]
