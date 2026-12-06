"""Large trading in a stock with no news or filing about it in the two days before. Follows up whether news then arrived, beside the same
stock a week earlier. How often news follows, nothing about price.

Version 2 (5 Dec 2026): company shares only, by the broker's asset kind. Version 1 stored nothing, so there is nothing to keep apart."""
from __future__ import annotations

from datetime import timedelta
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import anom_patterns as ap

QUIET = timedelta(hours=48)
FOLLOW = timedelta(hours=24)
MIN_PREMIUM, MIN_BLOCK = 250_000.0, 5_000_000.0

TRADES_SQL = """
    SELECT upper(primary_entity_id) AS t, type AS kind, occurred_at AS at, event_id::text AS id,
           coalesce((financial_data->>'premium_usd')::float, (financial_data->>'notional_usd')::float) AS usd
    FROM events
    WHERE occurred_at > $1 AND created_at > $1 AND (
          (type = 'options_flow' AND (financial_data->>'premium_usd')::float >= 250000
             AND tags && ARRAY['buyer_initiated', 'seller_initiated', 'opening_confirmed'])
       OR (type = 'equity_block' AND source = 'alpaca_extended_hours' AND (financial_data->>'notional_usd')::float >= 5000000))
"""


def _items(inputs: Inputs):
    return ap.by_ticker([*rows_of(inputs, "news"), *[r for r in rows_of(inputs, "events") if r.get("kind") in ap.CAUSE_KINDS]])


def detect(inputs: Inputs) -> List[Finding]:
    news, events = rows_of(inputs, "news"), rows_of(inputs, "events")
    if not ap.news_is_arriving(news, inputs.now - timedelta(hours=72), inputs.now):
        return []
    items = _items(inputs)
    first: dict = {}
    for r in sorted(rows_of(inputs, "trades"), key=lambda r: ap.when(r["at"])):
        at = ap.when(r["at"])
        stock = str(r["t"] or "")
        if not stock or not ap.is_company_share(stock, inputs.kinds) or at <= inputs.now - timedelta(hours=24) or at > inputs.now:
            continue
        key = (stock, at.astimezone(ap.NY).date())
        if key in first or ap.between(items.get(stock, []), at - QUIET, at):
            continue
        if stock in ap.report_due(events, key[1]):
            continue
        what = "an options trade" if r["kind"] == "options_flow" else "an after-hours block"
        first[key] = (float(r.get("usd") or 0.0), Finding(
            subject=stock, session=key[1], stocks=[stock],
            headline=f"{stock}: {what} of ${float(r.get('usd') or 0) / 1e6:.1f}M with no news or filing about it in the 48 hours before",
            cause=["Nothing stored explains it: no news item or filing in 48 hours, no report due."],
            numbers={"usd": r.get("usd"), "at": at.isoformat()}, evidence_ids=[str(r.get("id") or "")] if r.get("id") else [],
            checks=[Check(1, "whether news or a filing arrived within 24 hours, beside the same hour a week earlier", {"kind": "followed"})]))
    return [f for _, f in sorted(first.values(), key=lambda p: -p[0])]


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    at = ap.when(finding.numbers.get("at")) if finding.numbers.get("at") else None
    if at is None or inputs.now < at + FOLLOW:
        return None
    if not ap.news_is_arriving(rows_of(inputs, "news"), at, at + FOLLOW):
        return Verdict(None, "the news feed was not delivering in those 24 hours")
    items = _items(inputs).get(finding.subject, [])
    after = ap.between(items, at, at + FOLLOW)
    week = at - timedelta(days=7)
    earlier = "unknown" if not ap.news_is_arriving(rows_of(inputs, "news"), week, week + FOLLOW) else ("yes" if ap.between(items, week, week + FOLLOW) else "no")
    return Verdict(bool(after), f"news or a filing within 24 hours: {'yes' if after else 'no'}; the same hours a week earlier: {earlier}")


PATTERN = Pattern(
    id="anom_activity_before_news", version=2, needs_kinds=True, title="Activity Before Any News", claim="context", daily_cap=10, detect=detect, judge=judge,
    queries=(Query("trades", TRADES_SQL, 3), Query("news", ap.NEWS_SQL, 12), Query("events", ap.EVENTS_SQL, 12)), needs_closes=False, every_minutes=60)
