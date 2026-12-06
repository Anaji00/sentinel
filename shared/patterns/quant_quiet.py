"""A stock gone unusually quiet on ordinary-or-higher volume, followed to see whether a larger move came. Size only; says nothing of direction."""
from __future__ import annotations

from datetime import date
from statistics import median
from typing import Dict, List, Optional, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import quant_patterns as qp
from shared.utils import themes as th

CAP = 10
_TYPICAL: Dict[Tuple[int, int, date, int], Optional[float]] = {}       # one cross-section per (inputs, session, horizon): ten findings share it
_VOLUME_SQL = """
    SELECT ticker, percentile_cont(0.5) WITHIN GROUP (ORDER BY volume) FILTER (WHERE day > CURRENT_DATE - 15) AS recent,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY volume) AS usual
    FROM daily_bars
    WHERE ticker = ANY(ARRAY(
        SELECT ticker::text FROM daily_bars WHERE day = (SELECT max(day) FROM daily_bars WHERE ticker = 'SPY') AND close * volume > 5e7))
      AND day > ($1::timestamptz)::date AND volume > 0
    GROUP BY ticker
"""
# The names go in as an array so each is looked up by index: written as IN (subquery) the first pass after a restart ran past the 60 s limit (5 Dec 2026).


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if not days:
        return []
    volume = {r["ticker"]: (float(r["recent"]), float(r["usual"])) for r in rows_of(inputs, "volume") if r.get("recent") and r.get("usual")}
    found = []
    for ticker, (recent, usual) in volume.items():
        if ticker == th.BENCH or recent < usual:
            continue
        got = qp.quiet_reading(inputs.closes, ticker)
        if got is None or got["rank"] > qp.QUIET_PCT or got["range"] < qp.QUIET_MIN_RANGE:
            continue
        found.append((got["rank"], got["range"], ticker, recent / usual))
    out = []
    for rank, spread, ticker, ratio in sorted(found)[:CAP]:
        out.append(Finding(
            subject=ticker, session=days[-1], stocks=(ticker,),
            headline=f"{ticker} has gone unusually quiet: its last 10 closes span {spread:.1%}, narrower than {1 - rank:.0%} of the past year",
            numbers={"range_10": round(spread, 4), "rank_in_year": round(rank, 4), "volume_vs_usual": round(ratio, 2), "names_quiet": len(found)},
            checks=(Check(5, "whether it then moved against the S&P 500 by more, against its own past year, than the typical stock did"),),
        ))
    return out


def _typical(inputs: Inputs, days: List[date], start: int, sessions: int) -> Optional[float]:
    """The median stock's move against its own past year over the same sessions; None under 100 stocks."""
    key = (id(inputs.closes), len(inputs.closes), days[start], sessions)
    if key not in _TYPICAL:
        if len(_TYPICAL) > 64:
            _TYPICAL.clear()
        ratios = [r for r in (qp.long_ratio(inputs.closes, t, days, start, sessions) for t in inputs.closes if t != th.BENCH) if r is not None]
        _TYPICAL[key] = median(ratios) if len(ratios) >= 100 else None
    return _TYPICAL[key]


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    days = th.sessions_of(inputs.closes)
    if finding.session not in days:
        return None
    start = days.index(finding.session)
    own = qp.long_ratio(inputs.closes, finding.subject, days, start, check.sessions)
    if own is None:
        return None
    typical = _typical(inputs, days, start, check.sessions)
    if typical is None:
        return None
    return Verdict(bool(own > typical), f"moved {own:.2f}x its own usual; the typical stock moved {typical:.2f}x over the same {check.sessions} sessions")


PATTERN = Pattern(id="quant_quiet", version=1, title="Unusually quiet stock", claim="size", daily_cap=CAP, detect=detect, judge=judge,
                  queries=(Query("volume", _VOLUME_SQL, 370),), needs_closes=True, every_minutes=360)
