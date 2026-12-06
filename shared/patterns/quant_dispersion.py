"""How far apart stocks' monthly returns have spread, against the past year. A description of the market's state. It makes no claim about the
model's book or any return: that question is written down first in reports/Dispersion state registration - 5 Dec.md and has not been counted."""
from __future__ import annotations

from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Verdict
from shared.utils import quant_patterns as qp
from shared.utils import themes as th


def detect(inputs: Inputs) -> List[Finding]:
    series = qp.dispersion_series(inputs.closes)
    if len(series) < 2:
        return []
    rank = qp.dispersion_rank(series, len(series) - 1)
    before = qp.dispersion_rank(series, len(series) - 2)
    if rank is None or before is None:
        return []
    high, low = rank >= qp.DISPERSION_HIGH, rank <= qp.DISPERSION_LOW
    if not (high or low) or (high and before >= qp.DISPERSION_HIGH) or (low and before <= qp.DISPERSION_LOW):
        return []                                               # said once, when it starts
    day, value = series[-1]
    word = "further apart" if high else "closer together"
    return [Finding(
        subject="market", session=day,
        headline=f"Stocks have moved {word} over the past month than on {rank if high else 1 - rank:.0%} of days in the year before",
        numbers={"dispersion": round(value, 4), "rank_in_year": round(rank, 4), "state": "high" if high else "low"},
        checks=(Check(21, "whether the spread is still on the same side of its past-year middle"),),
    )]


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    series = qp.dispersion_series(inputs.closes)
    days = th.sessions_of(inputs.closes)
    if finding.session not in days or days.index(finding.session) + check.sessions >= len(days):
        return None
    then = days[days.index(finding.session) + check.sessions]
    at = next((i for i, (d, _) in enumerate(series) if d == then), None)
    rank = None if at is None else qp.dispersion_rank(series, at)
    if rank is None:
        return None
    return Verdict(rank > 0.5 if finding.numbers.get("state") == "high" else rank < 0.5, f"rank in the year before: {rank:.0%} on {then}")


PATTERN = Pattern(id="quant_dispersion", version=1, title="Spread of stock returns at an extreme", claim="context", daily_cap=1, detect=detect,
                  judge=judge, needs_closes=True, every_minutes=720)
