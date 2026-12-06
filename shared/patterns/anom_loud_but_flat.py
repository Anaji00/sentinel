"""A company event, news and large trading on one stock in a session while its price stayed unusually still. Follows up the size of what came.

Version 2 (5 Dec 2026): company shares only, capped at 5 a day (the largest companies qualify easily). To be retired if, at 40 judged
cases, the share that then moved more than usual is no higher than the share of all stored stocks that did over the same sessions. That
base is not 50%: single days have run from 42% to 78%."""
from __future__ import annotations

from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import anom_patterns as ap
from shared.utils import pattern_followup as pf
from shared.utils import themes as th

QUIET_RATIO = 0.5                        # under half its own usual move
MIN_KINDS = 3
COMPANY = ("filing", "insider_trade")

BLOCKS_SQL = """
    SELECT upper(primary_entity_id) AS t, 'equity_block' AS kind, occurred_at AS at, event_id::text AS id
    FROM events WHERE occurred_at > $1 AND created_at > $1 AND type = 'equity_block'
"""


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if len(days) < 2:
        return []
    session = days[-1]
    lo, hi = ap.session_close(days[-2]), ap.session_close(session)
    events = rows_of(inputs, "events")
    by = ap.by_ticker([*events, *rows_of(inputs, "blocks"), *rows_of(inputs, "news")])
    due = ap.report_due(events, session)
    out = []
    for stock, items in by.items():
        if stock == th.BENCH or stock in due or stock not in inputs.closes or not ap.is_company_share(stock, inputs.kinds):
            continue
        today = ap.between(items, lo, hi)
        kinds = sorted({k for _, k, _ in today if k in (*COMPANY, "news", "equity_block")})
        if len(kinds) < MIN_KINDS or not set(kinds) & set(COMPANY):
            continue
        m = ap.relative_move(stock, inputs.closes)
        if m is None or m["ratio"] >= QUIET_RATIO:
            continue
        words = {k: sum(1 for _, kk, _ in today if kk == k) for k in kinds}
        out.append(Finding(
            subject=stock, session=session, stocks=[stock],
            headline=f"{stock} had {', '.join(k.replace('_', ' ') for k in kinds)} in one session and moved only {abs(m['relative']):.1%} against the S&P 500",
            cause=[f"Stored in the session: {', '.join(f'{n} {k.replace(chr(95), chr(32))}' for k, n in words.items())}.",
                   f"Its usual move against the S&P 500 is {m['usual']:.1%}; no report is due."],
            numbers={"relative": m["relative"], "usual": m["usual"], "ratio": m["ratio"], "kinds": kinds},
            evidence_ids=[i for _, _, i in today if i][:30],
            checks=[Check(1, "whether it then moved more than its own usual", {"kind": "size"}),
                    Check(5, "whether it then moved more than its own usual", {"kind": "size"})]))
    return sorted(out, key=lambda f: (-len(f.numbers["kinds"]), f.numbers["ratio"]))


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = pf.size_after(finding.subject, finding.session, check.sessions, inputs.closes)
    if got is None:
        return None
    base = ap.share_larger(inputs.closes, finding.session, check.sessions)
    beside = "the same-days share is unknown" if base is None else f"{base[0]:.0%} of {base[1]:,} stored stocks moved more than their own usual over the same sessions"
    return Verdict(got["larger"], f"moved {got['ratio']:.1f} times its usual over {check.sessions} sessions; {beside}")


PATTERN = Pattern(
    id="anom_loud_but_flat", version=2, title="Loud But Flat", claim="size", daily_cap=5, detect=detect, judge=judge,
    queries=(Query("events", ap.EVENTS_SQL, 5), Query("blocks", BLOCKS_SQL, 5), Query("news", ap.NEWS_SQL, 5)), needs_closes=True, every_minutes=360,
    needs_kinds=True)
