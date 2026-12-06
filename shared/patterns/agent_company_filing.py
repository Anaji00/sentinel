"""The company's own filing arrives after a burst of news about it: an 8-K within five days (5 December 2026). Names the items filed beside what the press
said, without judging whether the filing confirms it; later says whether the stock moved more than its usual. Size only. No model: the model filing reader
failed its test on 3 December."""
from __future__ import annotations

from datetime import timedelta
from typing import List, Optional, Set

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap

LOOKBACK = 14
AFTER_DAYS = 5
FILINGS_SQL = """
    SELECT event_id::text AS id, primary_entity_id AS t, summary, occurred_at FROM events
    WHERE type = 'filing' AND occurred_at > $1 AND summary LIKE 'Material 8-K%' AND primary_entity_id IS NOT NULL
"""


def detect(inputs: Inputs) -> List[Finding]:
    heads = [h for _, _, h in ap.items(rows_of(inputs, "headlines"))]
    listed = ap.stocks_of(inputs)
    today = inputs.now.date()
    filings = [(ap.when(r["occurred_at"]), str(r["t"]).upper(), str(r["summary"]), str(r["id"])) for r in rows_of(inputs, "filings")]
    out: List[Finding] = []
    taken: Set[str] = set()
    for back in range(AFTER_DAYS, -1, -1):                       # the first burst a filing follows is the one reported
        day = today - timedelta(days=back)
        for b in ap.bursts_on(day, heads, listed, LOOKBACK):
            name = b["anchor"]
            if name not in listed or name in taken:
                continue
            later = sorted(f for f in filings if f[1] == name and f[0].date() > day and (f[0].date() - day).days <= AFTER_DAYS)
            if not later:
                continue
            at, _, summary, event_id = later[0]
            taken.add(name)
            out.append(Finding(
                subject=name, session=at.date(), headline=f"{name}: its own 8-K arrived {(at.date() - day).days} day(s) after a burst of news about it",
                cause=[f"The news, {day.isoformat()}: {ap.quoted(b['evidence'][0])}", f"The filing: {summary[:220]}"],
                numbers={"burst_day": day.isoformat(), "headlines": b["headlines"], "tone": b["tone"]}, stocks=[name], evidence_ids=[event_id],
                checks=[Check(1, "whether the stock then moved more than its own usual"), Check(5, "the same over five sessions")]))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    return ap.size_verdict(check, finding, inputs, larger_holds=True)


PATTERN = Pattern(id="agent_company_filing", version=1, title="Company filed after the news", claim="size", daily_cap=10, detect=detect, judge=judge,
                  queries=(ap.headlines(LOOKBACK + AFTER_DAYS + 1), Query("filings", FILINGS_SQL, AFTER_DAYS + 1), ap.RANKED), needs_closes=True, every_minutes=360)
