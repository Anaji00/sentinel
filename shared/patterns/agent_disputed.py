"""A story the subject or others are pushing back on: at least two sources within a day print a name with words of denial (5 December 2026). Context: it
quotes who says so, and later says whether the story's headlines died down. The word match has not been hand-checked: 50 findings are to be read before it is
trusted, and under 0.8 correct it is removed."""
from __future__ import annotations

from datetime import timedelta
from typing import Dict, List, Optional, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Verdict, rows_of
from shared.utils import agent_patterns as ap
from shared.utils import ripple as rp

MIN_HEADLINES = 10
MIN_SOURCES = 2


def detect(inputs: Inputs) -> List[Finding]:
    rows = [x for x in ap.items(rows_of(inputs, "headlines")) if inputs.now - timedelta(hours=24) < x[0] <= inputs.now]
    heads = [h for _, _, h in rows]
    listed = ap.stocks_of(inputs)
    day = inputs.now.date()
    out: List[Finding] = []
    for name in rp.anchors_of(heads, listed, MIN_HEADLINES):
        about = [x for x in rows if rp.mentions(name, [x[2]])]
        denials: Dict[str, Tuple] = {}
        for at, source, h in sorted(about, key=lambda x: x[0]):
            if ap.DISPUTE.search(h.text):
                denials.setdefault(source, (at, h))
        if len(denials) < MIN_SOURCES:
            continue
        stock = [name] if name in listed else []
        out.append(Finding(
            subject=name, session=day, headline=f"{name}: {len(denials)} sources print a denial or dispute within a day",
            cause=[f"{source}: {ap.quoted(h.text)}" for source, (_, h) in list(denials.items())[:3]],
            numbers={"headlines": len(about), "sources": len(denials)}, stocks=stock,
            checks=[Check(1, "whether headlines on it fell to under half")]))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    rows = ap.items(rows_of(inputs, "headlines"))
    after = finding.session + timedelta(days=1)
    if inputs.now.date() <= after:
        return None
    then = int(finding.numbers.get("headlines") or 0)
    now = len(rp.mentions(finding.subject, [h for _, _, h in rows if h.day == after]))
    if not then:
        return None
    return Verdict(held=now < then / 2, result=f"Headlines on {finding.subject}: {then} in the day of the dispute, {now} on {after.isoformat()}.")


PATTERN = Pattern(id="agent_disputed", version=1, title="Story disputed", claim="context", daily_cap=5, detect=detect, judge=judge,
                  queries=(ap.headlines(6), ap.RANKED), needs_closes=True, every_minutes=120)
