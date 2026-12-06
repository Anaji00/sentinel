"""Whether an alert's stock then moved more than it usually does, and what usually followed alerts of the same kind. Pure; no I/O.

Built 5 December 2026: the system stored 7,318 alerts in 14 days and none carried a record of what happened next. Size only. The stock's move against
the S&P 500 over the next 1 or 5 sessions is set beside the median of its own last 60 such moves. That is not "larger" half the time: on single days
the share of liquid stocks that did ran from 42% to 78%, so a family's record is printed beside the liquid stocks' share on the same days.
Nothing here says up or down.
"""
from __future__ import annotations

import json
from datetime import date
from statistics import median
from typing import Any, Collection, Dict, Mapping, MutableMapping, Optional, Sequence, Tuple

from shared.utils import themes as th

HELD_ID = "held"                 # the follow-up every stock alert gets
HORIZONS = (1, 5)
BASELINE, BASELINE_MIN = 60, 30
USUAL_MIN, USUAL_MIN_DATES = 30, 8
USUAL_KEY = "sentinel:patterns:usual"          # hash: alert family -> its lines, written by the pattern runner, read when an alert is stored
USUAL_TTL_SEC = 3 * 86400
USUAL_HEADER = "What followed earlier \""


def start_index(days: Sequence[date], from_day: date) -> Optional[int]:
    """The last stored session on or before the day the alert was made."""
    at = None
    for i, d in enumerate(days):
        if d > from_day:
            break
        at = i
    return at


def _against(series: Mapping[date, float], bench: Mapping[date, float], a: date, b: date) -> Optional[float]:
    x, y, p, q = series.get(a), series.get(b), bench.get(a), bench.get(b)
    return (y / x - 1.0) - (q / p - 1.0) if x and y and p and q else None


def size_after(stock: str, from_day: date, sessions: int, closes: th.Closes) -> Optional[Dict[str, Any]]:
    """{to, relative, usual, ratio, larger}, or None while the sessions or the prices are not all there."""
    days = th.sessions_of(closes)
    start = start_index(days, from_day)
    series, bench = closes.get(stock), closes.get(th.BENCH, {})
    if start is None or series is None or start + sessions >= len(days):
        return None
    moved = _against(series, bench, days[start], days[start + sessions])
    before = [abs(r) for j in range(max(0, start - sessions - BASELINE + 1), start - sessions + 1)
              for r in [_against(series, bench, days[j], days[j + sessions])] if r is not None]
    if moved is None or len(before) < BASELINE_MIN:
        return None
    usual = median(before)
    if usual <= 0:
        return None
    return {"to": days[start + sessions].isoformat(), "relative": round(moved, 5), "usual": round(usual, 5),
            "ratio": round(abs(moved) / usual, 3), "larger": abs(moved) > usual}


def stored_spec(text: Any) -> Dict[str, Any]:
    """A follow-up row's spec. Rows written before 5 Dec 20:00 UTC hold a JSON string inside the JSON column, so one more decode may be needed."""
    got = json.loads(text) if text else {}
    if isinstance(got, str):
        got = json.loads(got)
    if not isinstance(got, dict):
        raise ValueError(f"a follow-up spec is {type(got).__name__}, not an object")
    return got


def counted(rows: Sequence[Mapping[str, Any]]) -> Dict[Tuple[str, int], Tuple[int, int, int]]:
    """(family, sessions) -> (stock-days, larger, distinct dates). Repeat alerts on one stock and day count once."""
    units: Dict[Tuple[str, int], Dict[Tuple[str, str], bool]] = {}
    for r in rows:
        units.setdefault((str(r["family"]), int(r["sessions"])), {})[(str(r["subject"]), str(r["from_day"])[:10])] = bool(r["held"])
    return {k: (len(v), sum(v.values()), len({day for _, day in v})) for k, v in units.items()}


def same_days(rows: Sequence[Mapping[str, Any]], closes: th.Closes, stocks: Collection[str],
              cache: MutableMapping[Tuple[date, int], Optional[float]]) -> Dict[Tuple[str, int], float]:
    """(family, sessions) -> the share of `stocks` that moved more than their own usual from the same days, weighted as the family's cases are."""
    days = th.sessions_of(closes)
    units = {(str(r["family"]), int(r["sessions"]), str(r["subject"]), str(r["from_day"])[:10]) for r in rows}
    sums: Dict[Tuple[str, int], Tuple[float, int]] = {}
    for family, sessions, _, day in units:
        start = start_index(days, date.fromisoformat(day))
        if start is None:
            continue
        key = (days[start], sessions)
        if key not in cache:
            got = [g["larger"] for g in (size_after(s, days[start], sessions, closes) for s in stocks if s != th.BENCH) if g]
            cache[key] = sum(got) / len(got) if got else None
        share = cache[key]
        if share is not None:
            total, n = sums.get((family, sessions), (0.0, 0))
            sums[(family, sessions)] = (total + share, n + 1)
    return {k: total / n for k, (total, n) in sums.items()}


def usual_line(family: str, sessions: int, n: int, larger: int, dates: int, ordinary: Optional[float] = None) -> Optional[str]:
    if n < USUAL_MIN or dates < USUAL_MIN_DATES:
        return None
    after = "the next session" if sessions == 1 else f"the next {sessions} sessions"
    beside = "Not compared with other stocks on those days." if ordinary is None else f"Liquid stocks on the same days: {ordinary:.0%}."
    return (f"{USUAL_HEADER}{family}\" alerts: over {after} the stock moved against the S&P 500 by more than its own usual in "
            f"{larger} of {n} cases ({larger / n:.0%}, {dates} dates). {beside} Size only, not direction.")


def usual_lines(counts: Mapping[Tuple[str, int], Tuple[int, int, int]],
                ordinary: Optional[Mapping[Tuple[str, int], float]] = None) -> Dict[str, str]:
    """family -> its lines, only for families with enough behind them."""
    out: Dict[str, str] = {}
    for (family, sessions), c in sorted(counts.items()):
        line = usual_line(family, sessions, *c, ordinary=(ordinary or {}).get((family, sessions)))
        if line:
            out[family] = f"{out[family]}\n{line}" if family in out else line
    return out


__all__ = ["BASELINE", "BASELINE_MIN", "HELD_ID", "HORIZONS", "USUAL_HEADER", "USUAL_KEY", "USUAL_MIN", "USUAL_MIN_DATES", "USUAL_TTL_SEC",
           "counted", "same_days", "size_after", "start_index", "stored_spec",
           "usual_line", "usual_lines"]
