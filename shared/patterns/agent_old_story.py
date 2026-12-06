"""A burst of headlines that mostly retells what was already printed (5 December 2026). Stale news has moved prices less (Tetlock, 2011); this records which
bursts are stale and later says whether the stock's move was no larger than its usual. Size only."""
from __future__ import annotations

from datetime import timedelta
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Verdict, rows_of
from shared.utils import agent_patterns as ap
from shared.utils import ripple as rp
from shared.utils.llm_news import STALE_AT, staleness

LOOKBACK = 14
OLDER_THAN = timedelta(hours=48)
REPEAT_SHARE = 0.6


def detect(inputs: Inputs) -> List[Finding]:
    rows = ap.items(rows_of(inputs, "headlines"))
    heads = [h for _, _, h in rows]
    listed = ap.stocks_of(inputs)
    day = inputs.now.date()
    out: List[Finding] = []
    for b in ap.bursts_on(day, heads, listed, LOOKBACK):
        name = b["anchor"]
        today = rp.mentions(name, [h for h in heads if h.day == day])
        old = [(at, h) for at, _, h in rows if at <= inputs.now - OLDER_THAN and rp.mentions(name, [h])]
        old_texts = [h.text for _, h in old]
        repeats = [h for h in today if staleness(h.text, old_texts) >= STALE_AT]
        if len(repeats) < REPEAT_SHARE * len(today):
            continue
        first_at, first = min(old, key=lambda x: (staleness(repeats[0].text, [x[1].text]) < STALE_AT, x[0]))
        stock = [name] if name in listed else []
        out.append(Finding(
            subject=name, session=day, headline=f"{name}: {len(repeats)} of today's {len(today)} headlines repeat what was already printed",
            cause=[f"Said before, {first_at.date().isoformat()}: {ap.quoted(first.text)}", f"Today: {ap.quoted(repeats[0].text)}"],
            numbers={"headlines": len(today), "repeats": len(repeats), "share": round(len(repeats) / len(today), 2)}, stocks=stock,
            checks=[Check(1, "whether the stock's move was no larger than its own usual")] if stock else []))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    return ap.size_verdict(check, finding, inputs, larger_holds=False)


PATTERN = Pattern(id="agent_old_story", version=1, title="Old story, new headlines", claim="size", daily_cap=10, detect=detect, judge=judge,
                  queries=(ap.headlines(LOOKBACK + 1), ap.RANKED), needs_closes=True, every_minutes=120)
