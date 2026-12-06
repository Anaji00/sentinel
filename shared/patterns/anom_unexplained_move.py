"""A liquid stock moved far more than it usually does, on unusual volume, and nothing stored in three days explains it. Follows up whether an
explanation arrives. No direction claim.

Version 2 (5 Dec 2026, after the first live pass): of 15 version 1 findings 6 were funds or preferred shares, 10 sat outside the liquid
names, and two had a cause stored two to four days earlier. Now: over $50M traded in the session by its own query, at least twice its
usual volume, and causes counted from three days back. The title changed with the rule, so the two versions' follow-ups are not pooled."""
from __future__ import annotations

from datetime import timedelta
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import anom_patterns as ap
from shared.utils import pattern_followup as pf
from shared.utils import themes as th

MIN_RATIO, MIN_MOVE = 4.0, 0.04          # four times its usual move against the S&P 500, and at least 4 points
MIN_VOLUME_RATIO = 2.0                   # a move on ordinary volume is mostly its sector or the market
CAUSE_LOOKBACK = timedelta(days=3)       # results two days earlier still move a stock; news stamps can also run hours late


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if len(days) < 2:
        return []
    session, previous = days[-1], days[-2]
    news, events = rows_of(inputs, "news"), rows_of(inputs, "events")
    hi = ap.session_close(session)
    lo = min(ap.session_close(previous), hi - CAUSE_LOOKBACK)
    volume = ap.volume_ratios(rows_of(inputs, "liquid"), session)
    if not volume:
        return []                                  # no volumes for this session: nothing can be called liquid
    if not ap.news_is_arriving(news, lo - timedelta(hours=24), hi):
        return []                                  # no feed, so "no cause" cannot be said
    by_news, by_events = ap.by_ticker(news), ap.by_ticker(events)
    due = ap.report_due(events, session)
    found = []
    for stock in sorted(inputs.closes):
        if stock == th.BENCH or stock in due or not ap.is_company_share(stock, inputs.kinds) or volume.get(stock, 0.0) < MIN_VOLUME_RATIO:
            continue
        if not (inputs.closes[stock].get(previous) or 0.0) >= ap.MIN_PRICE:
            continue
        m = ap.relative_move(stock, inputs.closes)
        if m is None or m["ratio"] < MIN_RATIO or abs(m["relative"]) < MIN_MOVE:
            continue
        if ap.between(by_news.get(stock, []), lo, hi) or [e for e in ap.between(by_events.get(stock, []), lo, hi) if e[1] in ap.CAUSE_KINDS]:
            continue
        found.append((m["ratio"], Finding(
            subject=stock, session=session, stocks=[stock],
            headline=(f"{stock} moved {abs(m['relative']):.1%} against the S&P 500, {m['ratio']:.1f} times its usual, on {volume[stock]:.1f} times "
                      "its usual volume, with no news or filing stored for it"),
            cause=["Nothing stored in the three days to this close: no news item, filing, insider trade or earnings event; no report due."],
            numbers={"relative": m["relative"], "usual": m["usual"], "ratio": m["ratio"], "volume_ratio": round(volume[stock], 2)},
            checks=[Check(2, "whether news or a filing about it arrived in the sessions after", {"kind": "explained"}),
                    Check(5, "whether it again moved more than its own usual", {"kind": "size"})])))
    return [f for _, f in sorted(found, key=lambda p: -p[0])]


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    stock = finding.subject
    if check.spec.get("kind") == "size":
        got = pf.size_after(stock, finding.session, check.sessions, inputs.closes)
        return None if got is None else Verdict(got["larger"], f"moved {got['ratio']:.1f} times its usual over {check.sessions} sessions")
    news, events = rows_of(inputs, "news"), rows_of(inputs, "events")
    after = ap.session_close(finding.session)
    if not ap.news_is_arriving(news, after, inputs.now):
        return Verdict(None, "the news feed was not delivering, so absence means nothing")
    items = [i for i in ap.by_ticker(news).get(stock, []) if i[0] > after]
    items += [i for i in ap.by_ticker(events).get(stock, []) if i[0] > after and i[1] in ap.CAUSE_KINDS]
    if not items:
        return Verdict(False, "still no news or filing stored for it (stored news times can run hours late)")
    first = min(items)
    return Verdict(True, f"{len(items)} items arrived; the first, {first[1].replace('_', ' ')}, {(first[0] - after).total_seconds() / 3600:.0f} hours after the close")


PATTERN = Pattern(
    id="anom_unexplained_move", version=2, title="Heavy-Volume Move With No Stored Cause", claim="context", daily_cap=15, detect=detect, judge=judge,
    queries=(Query("news", ap.NEWS_SQL, 12), Query("events", ap.EVENTS_SQL, 12), Query("liquid", ap.LIQUID_SQL, 31)), needs_closes=True,
    every_minutes=360, needs_kinds=True)
