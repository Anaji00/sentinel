"""Stored facts about a scenario's subjects that nothing had read (13 December 2026).

Court cases, lobbying, page views, airspace bulletins, earnings and regulatory events, and what prediction markets
are pricing. Read for one scenario at a time; no model is called. A source that fails is counted and left out.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Sequence

from shared.utils import context_picks as cp
from shared.utils import switches
from shared.utils.courts import VENDOR_PARTY_NAMES
from shared.utils.lobbying import counted_reports
from shared.utils.quiet_failures import swallowed
from shared.utils.untrusted_text import sanitize_untrusted

logger = logging.getLogger("reasoning.subject_evidence")

MAX_SUBJECTS = 5
MAX_LINES = 10

_EVENTS_SQL = """
    SELECT type, primary_entity_id, occurred_at, headline FROM events
    WHERE type IN ('earnings_reaction', 'earnings_report', 'regulatory_event') AND primary_entity_id = ANY($1::text[])
      AND occurred_at > NOW() - INTERVAL '7 days' AND occurred_at <= NOW()
    ORDER BY occurred_at DESC LIMIT 6
"""
_COURT_SQL = """
    SELECT case_name, date_filed FROM court_cases
    WHERE date_filed > CURRENT_DATE - 180 AND case_name ~* $1 ORDER BY date_filed DESC LIMIT 20
"""
_LOBBY_SQL = """
    SELECT vendor, client_name, registrant, in_house, posted, filing_type, year, period, amount, issues
    FROM lobbying_filings WHERE vendor = $1 AND year >= $2
"""
_HOLDINGS_SQL = "SELECT count(DISTINCT disclosure_id) AS n FROM vendor_holdings WHERE vendor = $1"
_VIEWS_SQL = "SELECT day, views FROM wiki_pageviews_daily WHERE ticker = $1 ORDER BY day DESC LIMIT 31"
_CZIB_SQL = "SELECT title, country, valid_until FROM easa_czibs WHERE status = 'Active' AND valid_until >= CURRENT_DATE"
_MARKETS_SQL = """
    SELECT DISTINCT ON (prediction_market_data->>'market_id') headline, occurred_at FROM events
    WHERE type = 'prediction_market_trade' AND occurred_at > NOW() - INTERVAL '48 hours' AND occurred_at <= NOW()
      AND named_entities && $1::text[]
    ORDER BY prediction_market_data->>'market_id', occurred_at DESC
    LIMIT 4
"""


async def _part(name: str, read: Callable[[], Any], lines: List[str]) -> None:
    try:
        lines.extend(x for x in await read() if x)
    except Exception as exc:
        swallowed(f"reasoning.subject_evidence.{name}", exc, logger)


async def lines_for(db: Any, subjects: Sequence[str], about: str) -> List[str]:
    """Evidence lines for these subjects; `about` is the alert's own words, for places an airspace bulletin covers."""
    names = [str(s).strip().upper() for s in subjects if s][:MAX_SUBJECTS]
    today = datetime.now(timezone.utc).date()
    vendors: Dict[str, str] = {t: v for v, t in cp.VENDOR_TICKERS.items() if t in names}
    out: List[str] = []

    async def events() -> List[str]:
        return [cp.event_line(r, today) for r in await db.query(_EVENTS_SQL, names) or []]

    async def vendor_facts() -> List[str]:
        found: List[str] = []
        for ticker, vendor in vendors.items():
            pattern = r"\m(" + "|".join(VENDOR_PARTY_NAMES[vendor]) + r")"
            found.append(cp.court_line(ticker, await db.query(_COURT_SQL, pattern) or []))
            filings = await db.query(_LOBBY_SQL, vendor, today.year - 1) or []
            if switches.set_on(switches.LOBBYING_COUNTED_ONCE):
                filings = counted_reports(filings)
            found.append(cp.lobbying_line(ticker, filings))
            held = await db.query(_HOLDINGS_SQL, vendor) or []
            found.append(cp.holdings_line(ticker, int(held[0]["n"]) if held else 0))
        return [f for f in found if f]

    async def attention() -> List[str]:
        return [line for t in names if (line := cp.attention_line(t, await db.query(_VIEWS_SQL, t) or []))]

    async def airspace() -> List[str]:
        text = about.lower()
        return [f"- Airspace warning in force: {r['title']} (until {str(r['valid_until'])[:10]})"
                for r in await db.query(_CZIB_SQL) or []
                if any(c.strip().lower() in text for c in str(r["country"]).split(",") if c.strip())][:2]

    async def markets() -> List[str]:
        rows = await db.query(_MARKETS_SQL, [str(s) for s in subjects if s][:MAX_SUBJECTS] + names) or []
        return [f"- Prediction market, {str(r['occurred_at'])[:16]}: {r['headline']}" for r in rows]

    if names:
        for label, read in (("events", events), ("vendors", vendor_facts), ("attention", attention), ("markets", markets)):
            await _part(label, read, out)
    await _part("airspace", airspace, out)
    return [sanitize_untrusted(line, max_chars=260) for line in out[:MAX_LINES]]
