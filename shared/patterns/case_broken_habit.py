"""Two markets that usually move together (or opposite) stop doing so: oil and energy shares, oil and airlines, long bonds and utilities, and so on.

Context only (5 December 2026). The habit is measured on the 120 sessions before the last five; a pair counts only while it had one. The gap is what
the second moved over five sessions beyond what its habit with the first would give, in units of that pair's own usual five-session miss. It says that
the habit broke, not which side is right or what comes next.
"""
from __future__ import annotations

from datetime import date
from math import sqrt
from statistics import fmean
from typing import List, Mapping, Optional, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Verdict
from shared.utils import themes as th

PAIRS: Tuple[Tuple[str, str, str, str], ...] = (
    ("USO", "XLE", "oil", "energy shares"), ("USO", "JETS", "oil", "airlines"), ("GLD", "GDX", "gold", "gold miners"),
    ("TLT", "XLU", "long government bonds", "utilities"), ("QQQ", "SMH", "large technology", "chip makers"),
    ("SPY", "HYG", "the S&P 500", "high-yield bonds"), ("TLT", "KRE", "long government bonds", "regional banks"),
    ("QQQ", "NOBL", "large technology", "dividend payers"), ("GLD", "QQQ", "gold", "large technology"), ("USO", "QQQ", "oil", "large technology"),
)
LOOK, WINDOW = 120, 5
HABIT, GAP, STILL = 0.4, 3.0, 2.0


def measure(a: Mapping[date, float], b: Mapping[date, float], days: List[date], end: int) -> Optional[Tuple[float, float, float, float]]:
    """(habit correlation, gap in usual misses, first's move, second's move) over the five sessions ending at days[end]."""
    first = end - WINDOW - LOOK
    if first < 0 or any(d not in a or d not in b for d in days[first:end + 1]):
        return None
    xs = [a[days[i]] / a[days[i - 1]] - 1 for i in range(first + 1, end - WINDOW + 1)]
    ys = [b[days[i]] / b[days[i - 1]] - 1 for i in range(first + 1, end - WINDOW + 1)]
    mx, my = fmean(xs), fmean(ys)
    vx, vy = sum((x - mx) ** 2 for x in xs), sum((y - my) ** 2 for y in ys)
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    if vx <= 0 or vy <= 0:
        return None
    beta = cov / vx
    miss = sqrt(sum((y - my - beta * (x - mx)) ** 2 for x, y in zip(xs, ys)) / (len(xs) - 1))
    if miss <= 0:
        return None
    moved_a, moved_b = a[days[end]] / a[days[end - WINDOW]] - 1, b[days[end]] / b[days[end - WINDOW]] - 1
    gap = (moved_b - my * WINDOW - beta * (moved_a - mx * WINDOW)) / (miss * sqrt(WINDOW))
    return cov / sqrt(vx * vy), gap, moved_a, moved_b


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if not days:
        return []
    out: List[Finding] = []
    for a, b, first, second in PAIRS:
        got = measure(inputs.closes.get(a, {}), inputs.closes.get(b, {}), days, len(days) - 1)
        if got is None or abs(got[0]) < HABIT or abs(got[1]) < GAP:
            continue
        habit, gap, moved_a, moved_b = got
        week = days[-1].isocalendar()
        out.append(Finding(
            subject=f"{a}/{b}:{week[0]}-{week[1]}", session=days[-1], stocks=[b, a],
            headline=f"{second.capitalize()} broke from {first}: {b} {moved_b:+.1%} against {a} {moved_a:+.1%} over {WINDOW} sessions",
            cause=[f"Over the {LOOK} sessions before, they usually moved {'together' if habit > 0 else 'in opposite directions'} "
                   f"(correlation {habit:+.2f}). This week's gap is {abs(gap):.1f} times that pair's usual five-session miss.",
                   "No cause is identified from prices alone."],
            numbers={"habit": round(habit, 3), "gap": round(gap, 2), "pair": f"{a}/{b}"},
            checks=[Check(WINDOW, "whether the five sessions that follow are also outside the old habit")],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    days = th.sessions_of(inputs.closes)
    a, b = str(finding.numbers.get("pair", "/")).split("/")
    if finding.session not in days or days.index(finding.session) + check.sessions >= len(days):
        return None
    got = measure(inputs.closes.get(a, {}), inputs.closes.get(b, {}), days, days.index(finding.session) + check.sessions)
    if got is None:
        return None
    return Verdict(abs(got[1]) >= STILL, f"the following five sessions missed the habit measured before them by {abs(got[1]):.1f} usual misses")


PATTERN = Pattern(id="case_broken_habit", version=1, title="Two markets broke their usual habit", claim="context", daily_cap=5, detect=detect,
                  judge=judge, needs_closes=True, every_minutes=360)
